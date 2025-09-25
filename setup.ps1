# Permitir execução de scripts (só para o usuário atual)
Set-ExecutionPolicy RemoteSigned -Scope CurrentUser -Force

# Criar venv se não existir
if (-not (Test-Path "venv")) {
    python -m venv venv
}

# Ativar venv
.\venv\Scripts\Activate.ps1

# Instalar dependências
pip install -r requirements.txt

python app.py