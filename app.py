from flask import Flask, render_template, request, jsonify
import subprocess
import threading
import os
import requests
import uuid
from webhook_sender import WebhookSender

app = Flask(__name__)

APP_SESSION_UUID = str(uuid.uuid4())

# Store process handles
device_proc = None
mic_proc = None
transcriptions = []

# Lock for thread safety
proc_lock = threading.Lock()

WEBHOOK_URL = "https://n8n.erp24.pt/webhook/transcricaoGabriel"
webhook_sender = WebhookSender(WEBHOOK_URL)

@app.route('/')
def index():
    return render_template('index.html')

@app.route('/start', methods=['POST'])
def start_transcription():
    global device_proc, mic_proc
    data = request.json
    mode = data.get('mode')
    uuid = data.get('uuid')
    # Sempre use o APP_SESSION_UUID para todos os subprocessos e webhooks
    webhook_sender.set_uuid(APP_SESSION_UUID)
    with proc_lock:
        if mode == 'device' and device_proc is None:
            device_proc = subprocess.Popen([
                'python', 'test_suite.py',
                '-k', 'a8f835b6dd7f8f3a5668ca0d90ba84dff277292e',
                '--input', 'mic',
                '--system-device', '0',
                '--model', 'nova-2',
                '--webhook-url', 'https://n8n.erp24.pt/webhook/transcricaoGabriel',
                '--session-uuid', APP_SESSION_UUID
            ])
            return jsonify({'status': 'started device'})
        elif mode == 'mic' and mic_proc is None:
            mic_proc = subprocess.Popen([
                'python', 'test_suite.py',
                '-k', 'a8f835b6dd7f8f3a5668ca0d90ba84dff277292e',
                '--input', 'mic',
                '--mic-device', '4',
                '--model', 'nova-2',
                '--webhook-url', 'https://n8n.erp24.pt/webhook/a763a2d2-fda9-407a-a211-d2aa0e399c9a',
                '--session-uuid', APP_SESSION_UUID
            ])
            return jsonify({'status': 'started mic'})
    return jsonify({'status': 'already running'})

@app.route('/stop', methods=['POST'])
def stop_transcription():
    global device_proc, mic_proc
    data = request.json
    mode = data.get('mode')
    with proc_lock:
        if mode == 'device' and device_proc:
            device_proc.terminate()
            device_proc = None
            return jsonify({'status': 'stopped device'})
        elif mode == 'mic' and mic_proc:
            mic_proc.terminate()
            mic_proc = None
            return jsonify({'status': 'stopped mic'})
    return jsonify({'status': 'not running'})

@app.route('/transcriptions', methods=['GET'])
def get_transcriptions():
    return jsonify(transcriptions)

@app.route('/webhook', methods=['POST'])
def webhook():
    data = request.json
    text = data.get('transcript')
    if text:
        transcriptions.append(text)
    return '', 204

# New endpoint to fetch suggestions from external webhook
@app.route('/sugestoes', methods=['POST'])
def sugestoes():
    try:
        data = request.json
        uuid = data.get('uuid', APP_SESSION_UUID)
        r = requests.post(
            'https://n8n.erp24.pt/webhook/sugestao-assunto',
            json={"uuid": uuid},
            timeout=120
        )
        return r.text, r.status_code, {'Content-Type': r.headers.get('Content-Type', 'text/plain')}
    except Exception as e:
        return str(e), 500

@app.route('/session_uuid')
def get_session_uuid():
    return jsonify({"uuid": APP_SESSION_UUID})


# Endpoint para receber resposta do chat e retornar apenas o texto
@app.route('/chat_webhook', methods=['POST'])
def chat_webhook():
    data = request.json
    question = data.get('question')
    uuid = data.get('uuid')
    # Envia para o webhook externo
    r = requests.post(
        'https://n8n.erp24.pt/webhook/33f4233d-d3c4-4f27-905e-9fe2284cb941',
        json={"question": question, "uuid": uuid},
        timeout=180
    )
    # Sempre retorna apenas o texto da resposta, sem JSON
    try:
        resp_json = r.json()
        output = resp_json.get('output', '')
        # Se output for string, retorna só o texto
        if isinstance(output, str):
            return output, 200, {'Content-Type': 'text/plain; charset=utf-8'}
        # Se output não for string, retorna como texto
        return str(output), 200, {'Content-Type': 'text/plain; charset=utf-8'}
    except Exception:
        # Se não for JSON, retorna o texto puro
        return r.text, 200, {'Content-Type': 'text/plain; charset=utf-8'}

# Endpoint para encerrar a aplicação Flask
@app.route('/shutdown', methods=['POST'])
def shutdown():
    func = request.environ.get('werkzeug.server.shutdown')
    if func is not None:
        func()
    import os
    os._exit(0)

if __name__ == '__main__':
    app.run(debug=True)
