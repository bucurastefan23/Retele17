import socket
import sys
import threading
import json
import os
import struct

if len(sys.argv) < 2:
    print(f"Utilizare: python3 {sys.argv[0]} <PORT>")
    sys.exit(1)

PORT = int(sys.argv[1])
SERVER_DIR = "server_dir"

if not os.path.exists(SERVER_DIR):
    os.makedirs(SERVER_DIR)

clienti_conectati = []
ignore_watcher_fisiere = set()
lacat_clienti = threading.Lock()
lacat_ignore = threading.Lock()

def primeste_exact(soc, lungime):
    date = b''
    while len(date) < lungime:
        pachet = soc.recv(lungime - len(date))
        if not pachet:
            return None
        date += pachet
    return date

def trimite_mesaj(soc, header, corp=b''):
    try:
        header_bytes = json.dumps(header).encode('utf-8')
        soc.sendall(struct.pack('!I', len(header_bytes)) + header_bytes + corp)
    except Exception as e:
        print(f"[SERVER EROARE] Trimitere esuata: {e}")

def primeste_mesaj(soc):
    lungime_raw = soc.recv(4)
    if not lungime_raw or len(lungime_raw) < 4:
        return None, None
    lungime_header = struct.unpack('!I', lungime_raw)[0]
    header_bytes = primeste_exact(soc, lungime_header)
    if not header_bytes:
        return None, None
    header = json.loads(header_bytes.decode('utf-8'))
    
    corp = b''
    if 'dimensiune' in header and header['dimensiune'] > 0:
        corp = primeste_exact(soc, header['dimensiune'])
    return header, corp

def difuzeaza_la_ceilalti(emitator_soc, header, corp=b''):
    with lacat_clienti:
        for cl in clienti_conectati:
            if cl != emitator_soc:
                trimite_mesaj(cl, header, corp)

def genereaza_manifest():
    manifest = {}
    for radacina, _, fisiere in os.walk(SERVER_DIR):
        for f in fisiere:
            cale_relativa = os.path.relpath(os.path.join(radacina, f), SERVER_DIR)
            cale_absoluta = os.path.join(SERVER_DIR, cale_relativa)
            manifest[cale_relativa] = os.path.getmtime(cale_absoluta)
    return manifest

def trateaza_client(client_soc, adresa):
    print(f"[SERVER] Client nou conectat de la adresa: {adresa}")
    with lacat_clienti:
        clienti_conectati.append(client_soc)
        
    try:
        while True:
            header, corp = primeste_mesaj(client_soc)
            if not header:
                break
                
            actiune = header.get("actiune")
            cale = header.get("cale")
            
            if actiune == "CERE_MANIFEST":
                manifest_server = genereaza_manifest()
                trimite_mesaj(client_soc, {"actiune": "RASPUNS_MANIFEST", "manifest": manifest_server})
                
                manifest_client = header.get("manifest", {})
                for c, mtime_srv in manifest_server.items():
                    if c not in manifest_client or mtime_srv > manifest_client.get(c, 0):
                        cale_completa = os.path.join(SERVER_DIR, c)
                        try:
                            with open(cale_completa, "rb") as f:
                                date = f.read()
                            trimite_mesaj(client_soc, {"actiune": "SALVEAZA_FISIER", "cale": c, "dimensiune": len(date)}, date)
                        except Exception:
                            pass
                
            elif actiune == "SALVEAZA_FISIER":
                cale_completa = os.path.join(SERVER_DIR, cale)
                os.makedirs(os.path.dirname(cale_completa), exist_ok=True)
                
                with lacat_ignore:
                    ignore_watcher_fisiere.add(cale)
                    
                with open(cale_completa, "wb") as f:
                    f.write(corp)
                print(f"[SERVER] Am salvat fisierul propagat: {cale}")
                difuzeaza_la_ceilalti(client_soc, header, corp)
                
            elif actiune == "STERGE_FISIER":
                cale_completa = os.path.join(SERVER_DIR, cale)
                if os.path.exists(cale_completa):
                    with lacat_ignore:
                        ignore_watcher_fisiere.add(cale)
                    os.remove(cale_completa)
                    print(f"[SERVER] Am sters fisierul la cererea clientului: {cale}")
                difuzeaza_la_ceilalti(client_soc, header)
    except Exception as e:
        print(f"[SERVER] Eroare in comunicarea cu {adresa}: {e}")
    finally:
        with lacat_clienti:
            if client_soc in clienti_conectati:
                clienti_conectati.remove(client_soc)
        client_soc.close()
        print(f"[SERVER] Client deconectat: {adresa}")

def watcher_server():
    import time
    stare_veche = {}
    while True:
        try:
            stare_curenta = genereaza_manifest()
            
            for cale, mtime in stare_curenta.items():
                skip = False
                with lacat_ignore:
                    if cale in ignore_watcher_fisiere:
                        skip = True
                if skip:
                    continue
                if cale not in stare_veche or mtime > stare_veche[cale]:
                    print(f"[SERVER-WATCHER] Modificare manuala detectata pe server: {cale}")
                    cale_completa = os.path.join(SERVER_DIR, cale)
                    try:
                        with open(cale_completa, "rb") as f:
                            date = f.read()
                        with lacat_clienti:
                            for cl in clienti_conectati:
                                trimite_mesaj(cl, {"actiune": "SALVEAZA_FISIER", "cale": cale, "dimensiune": len(date)}, date)
                    except Exception:
                        pass
            
            for cale in list(stare_veche.keys()):
                eliminat = False
                with lacat_ignore:
                    if cale in ignore_watcher_fisiere:
                        ignore_watcher_fisiere.remove(cale)
                        eliminat = True
                if eliminat:
                    continue
                if cale not in stare_curenta:
                    print(f"[SERVER-WATCHER] Stergere manuala detectata pe server: {cale}")
                    with lacat_clienti:
                        for cl in clienti_conectati:
                            trimite_mesaj(cl, {"actiune": "STERGE_FISIER", "cale": cale})

            stare_veche = stare_curenta
        except Exception:
            pass
        time.sleep(1)

def main():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server:
        server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server.bind(("0.0.0.0", PORT))
        server.listen()
        print(f"[SERVER] Asculta pe portul {PORT}... Pregatit pentru sincronizare.")
        
        threading.Thread(target=watcher_server, daemon=True).start()
        
        while True:
            client_soc, adresa = server.accept()
            threading.Thread(target=trateaza_client, args=(client_soc, adresa), daemon=True).start()

if __name__ == "__main__":
    main()