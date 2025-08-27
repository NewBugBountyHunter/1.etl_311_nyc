# download_data.py
# Baixa dataset real (não incluído no GitHub por ser grande)
import kagglehub
import shutil 
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RAW_311 = ROOT / "data" / "raw"/ "311" 
RAW_311.mkdir(parents=True, exist_ok=True)

print(" Baixando dataset NYC 311 Service Requests ...")

path = kagglehub.dataset_download("new-york-city/ny-311-service-requests")
print(" Download concluído")
print("Arquivos salvos inicialmente em:", path)

for file in Path(path).glob("*.csv"):
    shutil.copy(file, RAW_311)
    print(f"Arquivo copiado para {RAW_311}:{file.name}")

print(" Tudo Pronto! Agora os CSV's estão na pasta data/raw/311")