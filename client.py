import socket
import json
import os
import sys
import time
import threading
import struct

if len(sys.argv) < 4:
    print(f"Utilizare: python3 {sys.argv[0]} <HOST> <PORT> <DIRECTOR_LOCAL>")
    sys.exit(1)

SERVER_HOST = sys.argv[1]
PORT = int(sys.argv[2])
CLIENT_DIR = sys.argv[3]

if not os.path.exists(CLIENT_DIR):
    os.makedirs(CLIENT_DIR)

ignora_evenimente = set()
lacat_ignorare = threading.Lock()

def primeste_exact(soc, lungime):
    date = b''
    while len(date) < lungime:
        pachet = soc.recv(lungime - len(date))
        if not pachet: return None
        date += pachet
    return date

def trimite_mesaj(soc, header, corp=b''):
    try:
        header_bytes = json.dumps(header).encode('utf-8')
        soc.sendall(struct.pack('!I', len(header_bytes)) + header_bytes + corp)
    except Exception:
        pass

def primeste_mesaj(soc):
    try:
        lungime_raw = soc.recv(4)
        if not lungime_raw or len(lungime_raw) < 4: return None, None
        lungime_header = struct.unpack('!I', lungime_raw)[0]
        header_bytes = primeste_exact(soc, lungime_header)
        if not header_bytes: return None, None
        header = json.loads(header_bytes.decode('utf-8'))
        
        corp = b''
        if 'dimensiune' in header and header['dimensiune'] > 0:
            corp = primeste_exact(soc, header['dimensiune'])
        return header, corp
    except Exception:
        return None, None

def genereaza_manifest_local():
        manifest = {}
        for radacina, _, fisiere in os.walk(CLIENT_DIR):
            for f in fisiere:
                cale_relativa = os.path.relpath(os.path.join(radacina, f), CLIENT_DIR)
                cale_absoluta = os.path.join(CLIENT_DIR, cale_relativa)
                manifest[cale_relativa] = os.path.getmtime(cale_absoluta)
        return manifest

def asculta_server(soc):
    global ignora_evenimente
    try:
        while True:
            header, corp = primeste_mesaj(soc)
            if not header: break
            
            actiune = header.get("actiune")
            cale = header.get("cale")
            cale_completa = os.path.join(CLIENT_DIR, cale)
            
            if actiune == "SALVEAZA_FISIER":
                print(f"[{CLIENT_DIR}] Retea -> Salvare fisier: {cale}")
                os.makedirs(os.path.dirname(cale_completa), exist_ok=True)
                with lacat_ignorare:
                    ignora_evenimente.add(cale)
                with open(cale_completa, "wb") as f:
                    f.write(corp)
                    
            elif actiune == "STERGE_FISIER":
                print(f"[{CLIENT_DIR}] Retea -> Stergere fisier: {cale}")
                if os.path.exists(cale_completa):
                    with lacat_ignorare:
                        ignora_evenimente.add(cale)
                    os.remove(cale_completa)
    except Exception as e:
        print(f"[{CLIENT_DIR}] Conexiune intrerupta cu serverul: {e}")

def watcher_local(soc):
    stare_veche = genereaza_manifest_local()
    while True:
        try:
            stare_curenta = genereaza_manifest_local()
            
            for cale, mtime in stare_curenta.items():
                with lacat_ignorare:
                    if cale in ignora_evenimente:
                        continue
                if cale not in stare_veche or mtime > stare_veche[cale]:
                    print(f"[{CLIENT_DIR}-WATCHER] Schimbare locala detectata: {cale}")
                    cale_completa = os.path.join(CLIENT_DIR, cale)
                    with open(cale_completa, "rb") as f:
                        date = f.read()
                    trimite_mesaj(soc, {"actiune": "SALVEAZA_FISIER", "cale": cale, "dimensiune": len(date)}, date)
            
            for cale in list(stare_veche.keys()):
                with lacat_ignorare:
                    if cale in ignora_evenimente:
                        ignora_evenimente.remove(cale)
                        continue
                if cale not in stare_curenta:
                    print(f"[{CLIENT_DIR}-WATCHER] Stergere locala detectata: {cale}")
                    trimite_mesaj(soc, {"actiune": "STERGE_FISIER", "cale": cale})
                    
            stare_veche = stare_curenta
        except Exception as e:
            print(f"Eroare Watcher client: {e}")
            break
        time.sleep(1)

def executa_sincronizare_initiala(soc):
    print(f"[{CLIENT_DIR}] Se initiaza sincronizarea initiala...")
    manifest_local = genereaza_manifest_local()
    trimite_mesaj(soc, {"actiune": "CERE_MANIFEST", "manifest": manifest_local})
    
    header, _ = primeste_mesaj(soc)
    if not header or header.get("actiune") != "RASPUNS_MANIFEST":
        return False
        
    manifest_server = header.get("manifest", {})
    
    for cale in list(manifest_local.keys()):
        if cale not in manifest_server:
            os.remove(os.path.join(CLIENT_DIR, cale))
            
    for cale in manifest_local:
        if cale not in manifest_server:
            cale_completa = os.path.join(CLIENT_DIR, cale)
            try:
                with open(cale_completa, "rb") as f:
                    date = f.read()
                trimite_mesaj(soc, {"actiune": "SALVEAZA_FISIER", "cale": cale, "dimensiune": len(date)}, date)
            except Exception:
                pass

    print(f"[{CLIENT_DIR}] Sincronizare initiala incheiata cu succes.")
    return True

def porneste_bucla_conexiunii():
    while True:
        try:
            print(f"[{CLIENT_DIR}] Conectare la {SERVER_HOST}:{PORT}...")
            soc = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            soc.connect((SERVER_HOST, PORT))
            print(f"[{CLIENT_DIR}] Conexiune stabilita!")
            
            if executa_sincronizare_initiala(soc):
                t_asculta = threading.Thread(target=asculta_server, args=(soc,), daemon=True)
                t_watcher = threading.Thread(target=watcher_local, args=(soc,), daemon=True)
                
                t_asculta.start()
                t_watcher.start()
                
                t_asculta.join()
        except Exception as e:
            print(f"Eroare de conexiune: {e}. Reincercare in 3 secunde...")
        time.sleep(3)

if __name__ == "__main__":
    porneste_bucla_conexiunii()