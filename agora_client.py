import http.server
import socketserver
import webbrowser
import threading
import time
import os
import json
import requests
import uuid
from http import HTTPStatus
import urllib.parse
import asyncio
import websockets
import sys

# Конфигурация
SERVER_URL = "https://beresta-server.onrender.com"
LOCAL_PORT = 8000
WEBSOCKET_URL = "wss://beresta-server.onrender.com"  # WebSocket URL

class AgoraCallClient:
    """Клиент для работы с Agora через ваш сервер"""
    
    def __init__(self):
        self.current_user = None
        self.ws_connection = None
        self.ws_thread = None
        self.running = False
        self.incoming_call_handler = None
        
    def set_current_user(self, email):
        """Установить текущего пользователя"""
        self.current_user = email
        print(f"👤 Текущий пользователь: {email}")
        
    async def connect_websocket(self):
        """Подключиться к WebSocket серверу"""
        if not self.current_user:
            print("❌ Не установлен пользователь для WebSocket")
            return False
        
        try:
            ws_url = f"{WEBSOCKET_URL}?email={self.current_user}"
            print(f"🔗 Подключение к WebSocket: {ws_url}")
            
            self.ws_connection = await websockets.connect(ws_url)
            print("✅ WebSocket подключен")
            
            # Отправляем информацию о пользователе
            await self.ws_connection.send(json.dumps({
                'type': 'user_online',
                'email': self.current_user
            }))
            
            # Запускаем прослушивание сообщений
            self.running = True
            await self.listen_messages()
            
            return True
            
        except Exception as e:
            print(f"❌ Ошибка подключения WebSocket: {e}")
            return False
    
    async def listen_messages(self):
        """Слушать сообщения от WebSocket сервера"""
        try:
            while self.running and self.ws_connection:
                message = await self.ws_connection.recv()
                if message:
                    await self.handle_websocket_message(message)
        except websockets.exceptions.ConnectionClosed:
            print("❌ WebSocket соединение закрыто")
        except Exception as e:
            print(f"❌ Ошибка чтения WebSocket: {e}")
    
    async def handle_websocket_message(self, message):
        """Обработать сообщение от WebSocket"""
        try:
            data = json.loads(message)
            message_type = data.get('type')
            
            print(f"📨 Получено WebSocket сообщение: {message_type}")
            
            if message_type == 'incoming_call':
                await self.handle_incoming_call(data)
            elif message_type == 'connection_established':
                print(f"✅ Подключение подтверждено: {data}")
            elif message_type == 'user_status_changed':
                print(f"👤 Изменение статуса: {data.get('email')} - {data.get('status')}")
            elif message_type == 'call_notification_sent':
                print(f"📞 Уведомление о звонке отправлено: {data}")
            elif message_type == 'call_notification_failed':
                print(f"❌ Ошибка отправки уведомления: {data.get('error')}")
            
        except json.JSONDecodeError:
            print(f"📨 Текстовое сообщение: {message}")
    
    async def handle_incoming_call(self, data):
        """Обработать входящий звонок"""
        print(f"📞 ВХОДЯЩИЙ ЗВОНОК!")
        print(f"   От: {data.get('callerEmail')}")
        print(f"   Канал: {data.get('channelName')}")
        print(f"   Тип: {data.get('callType')}")
        
        # Сохраняем информацию о звонке
        self.last_incoming_call = data
        
        # Если есть обработчик, вызываем его
        if self.incoming_call_handler:
            await self.incoming_call_handler(data)
        else:
            print("⚠️  Нет обработчика входящих звонков")
    
    async def send_call_notification(self, receiver_email, channel_name, caller_name, call_type="audio"):
        """Отправить уведомление о звонке через WebSocket"""
        if not self.ws_connection:
            print("❌ WebSocket не подключен")
            return False
        
        try:
            message = {
                'type': 'call_notification',
                'receiverEmail': receiver_email,
                'channelName': channel_name,
                'callerEmail': self.current_user,
                'callerName': caller_name,
                'callType': call_type
            }
            
            await self.ws_connection.send(json.dumps(message))
            print(f"📞 Уведомление о звонке отправлено: {receiver_email}")
            return True
            
        except Exception as e:
            print(f"❌ Ошибка отправки уведомления: {e}")
            return False
    
    def register_incoming_call_handler(self, handler):
        """Зарегистрировать обработчик входящих звонков"""
        self.incoming_call_handler = handler
        print("🔄 Зарегистрирован обработчик входящих звонков")
    
    async def disconnect(self):
        """Отключиться от WebSocket"""
        self.running = False
        if self.ws_connection:
            await self.ws_connection.close()
            self.ws_connection = None
            print("🔌 WebSocket отключен")

class AgoraHTTPRequestHandler(http.server.SimpleHTTPRequestHandler):
    """HTTP обработчик с интеграцией Agora"""
    
    agora_client = AgoraCallClient()
    
    def do_GET(self):
        """Обработка GET запросов"""
        try:
            parsed_path = urllib.parse.urlparse(self.path)
            path = parsed_path.path
            
            if path == '/':
                # Главная страница
                self.serve_index()
            elif path == '/health':
                # Проверка здоровья
                self.send_health()
            elif path.startswith('/check-incoming-calls/'):
                # Проверка входящих звонков через HTTP long polling
                self.handle_check_incoming_calls(path)
            elif os.path.exists('.' + path):
                # Статические файлы
                super().do_GET()
            else:
                # 404 для неизвестных путей
                self.send_not_found()
                
        except Exception as e:
            print(f"❌ Ошибка обработки GET запроса: {e}")
            self.send_error(500, f"Internal Server Error: {str(e)}")
    
    def do_POST(self):
        """Обработка POST запросов"""
        try:
            content_length = int(self.headers.get('Content-Length', 0))
            post_data = self.rfile.read(content_length) if content_length > 0 else b'{}'
            
            parsed_path = urllib.parse.urlparse(self.path)
            path = parsed_path.path
            
            if path == '/login':
                # Вход пользователя
                self.handle_login(post_data)
            elif path == '/send-call':
                # Отправка звонка
                self.handle_send_call(post_data)
            elif path == '/agora/create-call':
                # Создание Agora звонка
                self.handle_create_call(post_data)
            elif path == '/agora/token':
                # Получение токена Agora
                self.handle_agora_token(post_data)
            elif path == '/end-call':
                # Завершение звонка
                self.handle_end_call(post_data)
            elif path == '/accept-call':
                # Принятие звонка
                self.handle_accept_call(post_data)
            else:
                self.send_not_found()
                
        except Exception as e:
            print(f"❌ Ошибка обработки POST запроса: {e}")
            self.send_error(500, f"Internal Server Error: {str(e)}")
    
    def do_OPTIONS(self):
        """Обработка CORS preflight запросов"""
        self.send_cors_headers()
        self.send_response(200)
        self.end_headers()
    
    def send_cors_headers(self):
        """Отправка CORS заголовков"""
        self.send_header('Access-Control-Allow-Origin', '*')
        self.send_header('Access-Control-Allow-Methods', 'GET, POST, OPTIONS')
        self.send_header('Access-Control-Allow-Headers', 'Content-Type')
        self.send_header('Access-Control-Max-Age', '86400')
    
    def send_json_response(self, data, status=200):
        """Отправка JSON ответа"""
        self.send_response(status)
        self.send_header('Content-Type', 'application/json; charset=utf-8')
        self.send_cors_headers()
        self.end_headers()
        
        json_data = json.dumps(data, ensure_ascii=False)
        self.wfile.write(json_data.encode('utf-8'))
    
    def serve_index(self):
        """Обслуживание главной страницы"""
        try:
            if os.path.exists('index.html'):
                with open('index.html', 'rb') as f:
                    content = f.read()
                
                self.send_response(200)
                self.send_header('Content-Type', 'text/html; charset=utf-8')
                self.send_header('Content-Length', str(len(content)))
                self.end_headers()
                self.wfile.write(content)
            else:
                # Если index.html не существует, создаем его
                self.create_index_html()
                self.serve_index()
                
        except Exception as e:
            print(f"❌ Ошибка обслуживания index.html: {e}")
            self.send_error(500, f"Cannot serve index.html: {str(e)}")
    
    def handle_login(self, post_data):
        """Обработка входа пользователя"""
        try:
            data = json.loads(post_data.decode('utf-8'))
            
            email = data.get('email')
            name = data.get('name')
            
            if not email or not name:
                self.send_json_response({
                    'success': False,
                    'error': 'Email и имя обязательны'
                }, 400)
                return
            
            # Устанавливаем текущего пользователя в Agora клиент
            self.agora_client.set_current_user(email)
            
            # Запускаем WebSocket в отдельном потоке
            def run_websocket():
                loop = asyncio.new_event_loop()
                asyncio.set_event_loop(loop)
                loop.run_until_complete(self.agora_client.connect_websocket())
            
            self.agora_client.ws_thread = threading.Thread(target=run_websocket, daemon=True)
            self.agora_client.ws_thread.start()
            
            self.send_json_response({
                'success': True,
                'message': 'Вход выполнен',
                'user': {
                    'email': email,
                    'name': name
                }
            })
            
        except json.JSONDecodeError:
            self.send_json_response({'success': False, 'error': 'Неверный JSON'}, 400)
        except Exception as e:
            print(f"❌ Ошибка входа: {e}")
            self.send_json_response({'success': False, 'error': str(e)}, 500)
    
    def handle_send_call(self, post_data):
        """Отправка звонка через HTTP"""
        try:
            data = json.loads(post_data.decode('utf-8'))
            
            channel_name = data.get('channelName')
            caller_email = data.get('callerEmail')
            receiver_email = data.get('receiverEmail')
            call_type = data.get('callType', 'audio')
            caller_name = data.get('callerName', 'Пользователь')
            
            if not channel_name or not caller_email or not receiver_email:
                self.send_json_response({
                    'success': False,
                    'error': 'Не указаны обязательные поля'
                }, 400)
                return
            
            # Отправляем запрос на ваш сервер
            response = requests.post(f"{SERVER_URL}/send-call", json={
                'channelName': channel_name,
                'callerEmail': caller_email,
                'receiverEmail': receiver_email,
                'callType': call_type,
                'callerName': caller_name
            }, timeout=10)
            
            if response.status_code == 200:
                result = response.json()
                self.send_json_response(result)
            else:
                self.send_json_response({
                    'success': False,
                    'error': f'Ошибка сервера: {response.status_code}'
                }, 500)
                
        except requests.exceptions.RequestException as e:
            print(f"❌ Ошибка отправки звонка: {e}")
            self.send_json_response({
                'success': False,
                'error': f'Ошибка соединения: {str(e)}'
            }, 500)
        except json.JSONDecodeError:
            self.send_json_response({'success': False, 'error': 'Неверный JSON'}, 400)
        except Exception as e:
            print(f"❌ Ошибка отправки звонка: {e}")
            self.send_json_response({'success': False, 'error': str(e)}, 500)
    
    def handle_create_call(self, post_data):
        """Создание Agora звонка"""
        try:
            data = json.loads(post_data.decode('utf-8'))
            
            caller_email = data.get('callerEmail')
            receiver_email = data.get('receiverEmail')
            call_type = data.get('callType', 'audio')
            
            # Генерируем уникальное имя канала
            channel_name = f"call_{caller_email}_{receiver_email}_{int(time.time())}"
            
            # Отправляем запрос на ваш сервер
            response = requests.post(f"{SERVER_URL}/agora/create-call", json={
                'callerEmail': caller_email,
                'receiverEmail': receiver_email,
                'callType': call_type,
                'channelName': channel_name
            }, timeout=10)
            
            if response.status_code == 200:
                result = response.json()
                self.send_json_response({
                    'success': True,
                    'channel_name': channel_name,
                    'server_response': result
                })
            else:
                self.send_json_response({
                    'success': False,
                    'error': f'Ошибка создания звонка: {response.status_code}'
                }, 500)
                
        except requests.exceptions.RequestException as e:
            print(f"❌ Ошибка создания звонка: {e}")
            self.send_json_response({
                'success': False,
                'error': f'Ошибка соединения: {str(e)}'
            }, 500)
        except Exception as e:
            print(f"❌ Ошибка создания звонка: {e}")
            self.send_json_response({'success': False, 'error': str(e)}, 500)
    
    def handle_agora_token(self, post_data):
        """Получение токена Agora"""
        try:
            data = json.loads(post_data.decode('utf-8'))
            
            channel_name = data.get('channelName')
            user_id = data.get('userId', 0)
            
            if not channel_name:
                self.send_json_response({
                    'success': False,
                    'error': 'Не указано имя канала'
                }, 400)
                return
            
            # Получаем токен с вашего сервера
            response = requests.get(f"{SERVER_URL}/agora/token/{channel_name}/{user_id}", timeout=10)
            
            if response.status_code == 200:
                result = response.json()
                self.send_json_response(result)
            else:
                self.send_json_response({
                    'success': False,
                    'error': f'Ошибка получения токена: {response.status_code}'
                }, 500)
                
        except requests.exceptions.RequestException as e:
            print(f"❌ Ошибка получения токена: {e}")
            self.send_json_response({
                'success': False,
                'error': f'Ошибка соединения: {str(e)}'
            }, 500)
        except Exception as e:
            print(f"❌ Ошибка получения токена: {e}")
            self.send_json_response({'success': False, 'error': str(e)}, 500)
    
    def handle_check_incoming_calls(self, path):
        """Проверка входящих звонков через long polling"""
        try:
            # Извлекаем email из пути
            parts = path.split('/')
            if len(parts) >= 3:
                email = parts[2]
                
                # Получаем параметры запроса
                query_params = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
                timeout = int(query_params.get('timeout', [30])[0])
                
                # Отправляем запрос на ваш сервер
                response = requests.get(f"{SERVER_URL}/check-incoming-calls/{email}?timeout={timeout}", timeout=timeout + 5)
                
                if response.status_code == 200:
                    result = response.json()
                    self.send_json_response(result)
                else:
                    self.send_json_response({
                        'success': False,
                        'error': f'Ошибка проверки звонков: {response.status_code}'
                    }, 500)
            else:
                self.send_json_response({'success': False, 'error': 'Не указан email'}, 400)
                
        except requests.exceptions.RequestException as e:
            print(f"❌ Ошибка проверки звонков: {e}")
            self.send_json_response({
                'success': False,
                'error': f'Ошибка соединения: {str(e)}'
            }, 500)
        except Exception as e:
            print(f"❌ Ошибка проверки звонков: {e}")
            self.send_json_response({'success': False, 'error': str(e)}, 500)
    
    def handle_end_call(self, post_data):
        """Завершение звонка"""
        try:
            data = json.loads(post_data.decode('utf-8'))
            
            channel_name = data.get('channelName')
            
            if not channel_name:
                self.send_json_response({
                    'success': False,
                    'error': 'Не указано имя канала'
                }, 400)
                return
            
            # Отправляем запрос на ваш сервер
            response = requests.post(f"{SERVER_URL}/end-call", json={
                'channelName': channel_name
            }, timeout=10)
            
            if response.status_code == 200:
                result = response.json()
                self.send_json_response(result)
            else:
                self.send_json_response({
                    'success': False,
                    'error': f'Ошибка завершения звонка: {response.status_code}'
                }, 500)
                
        except requests.exceptions.RequestException as e:
            print(f"❌ Ошибка завершения звонка: {e}")
            self.send_json_response({
                'success': False,
                'error': f'Ошибка соединения: {str(e)}'
            }, 500)
        except Exception as e:
            print(f"❌ Ошибка завершения звонка: {e}")
            self.send_json_response({'success': False, 'error': str(e)}, 500)
    
    def handle_accept_call(self, post_data):
        """Принятие входящего звонка"""
        try:
            data = json.loads(post_data.decode('utf-8'))
            
            channel_name = data.get('channelName')
            user_email = data.get('userEmail')
            
            if not channel_name or not user_email:
                self.send_json_response({
                    'success': False,
                    'error': 'Не указаны обязательные поля'
                }, 400)
                return
            
            # Уведомляем о принятии звонка (в реальном приложении нужно уведомить сервер)
            self.send_json_response({
                'success': True,
                'message': 'Звонок принят',
                'channel_name': channel_name
            })
            
        except Exception as e:
            print(f"❌ Ошибка принятия звонка: {e}")
            self.send_json_response({'success': False, 'error': str(e)}, 500)
    
    def send_health(self):
        """Проверка здоровья сервера"""
        try:
            # Проверяем соединение с основным сервером
            response = requests.get(f"{SERVER_URL}/health", timeout=5)
            
            server_status = "доступен" if response.status_code == 200 else "недоступен"
            
            self.send_json_response({
                'success': True,
                'status': 'healthy',
                'timestamp': time.time(),
                'main_server': server_status,
                'local_client': 'running',
                'websocket_connected': self.agora_client.ws_connection is not None,
                'current_user': self.agora_client.current_user
            })
            
        except requests.exceptions.RequestException:
            self.send_json_response({
                'success': False,
                'error': 'Main server unreachable',
                'local_client': 'running'
            }, 502)
    
    def send_not_found(self):
        """404 Not Found"""
        self.send_json_response({
            'success': False,
            'error': 'Not Found',
            'path': self.path
        }, 404)
    
    def create_index_html(self):
        """Создание файла index.html с полноценным клиентом"""
        print("📄 Создаю файл index.html...")
        
        html_content = '''<!DOCTYPE html>
<html lang="ru">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Береста - Клиент для звонков</title>
    <link rel="stylesheet" href="https://cdnjs.cloudflare.com/ajax/libs/font-awesome/6.4.0/css/all.min.css">
    <style>
        * {
            margin: 0;
            padding: 0;
            box-sizing: border-box;
            font-family: 'Segoe UI', Tahoma, Geneva, Verdana, sans-serif;
        }
        
        body {
            background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
            min-height: 100vh;
            display: flex;
            justify-content: center;
            align-items: center;
            padding: 20px;
        }
        
        .container {
            max-width: 800px;
            width: 100%;
            background: white;
            border-radius: 20px;
            box-shadow: 0 20px 40px rgba(0,0,0,0.2);
            overflow: hidden;
        }
        
        .header {
            background: linear-gradient(to right, #4A00E0, #8E2DE2);
            color: white;
            padding: 30px;
            text-align: center;
        }
        
        .header h1 {
            font-size: 2.5rem;
            margin-bottom: 10px;
            display: flex;
            align-items: center;
            justify-content: center;
            gap: 15px;
        }
        
        .header h1 i {
            font-size: 2.2rem;
        }
        
        .status-bar {
            display: flex;
            justify-content: space-between;
            align-items: center;
            background: #f8f9fa;
            padding: 15px 30px;
            border-bottom: 1px solid #e9ecef;
        }
        
        .status-item {
            display: flex;
            align-items: center;
            gap: 10px;
            font-size: 14px;
        }
        
        .status-indicator {
            width: 12px;
            height: 12px;
            border-radius: 50%;
        }
        
        .status-online {
            background: #28a745;
            animation: pulse 2s infinite;
        }
        
        .status-offline {
            background: #dc3545;
        }
        
        @keyframes pulse {
            0% { opacity: 1; }
            50% { opacity: 0.5; }
            100% { opacity: 1; }
        }
        
        .content {
            padding: 30px;
        }
        
        .card {
            background: #f8f9fa;
            border-radius: 15px;
            padding: 25px;
            margin-bottom: 20px;
            border: 1px solid #e9ecef;
            transition: transform 0.3s;
        }
        
        .card:hover {
            transform: translateY(-5px);
        }
        
        .card-title {
            font-size: 1.3rem;
            color: #333;
            margin-bottom: 20px;
            display: flex;
            align-items: center;
            gap: 10px;
        }
        
        .form-group {
            margin-bottom: 20px;
        }
        
        label {
            display: block;
            margin-bottom: 8px;
            font-weight: 600;
            color: #555;
        }
        
        input, select {
            width: 100%;
            padding: 12px 15px;
            border: 2px solid #ddd;
            border-radius: 10px;
            font-size: 16px;
            transition: border-color 0.3s;
        }
        
        input:focus, select:focus {
            outline: none;
            border-color: #4A00E0;
        }
        
        .btn {
            background: linear-gradient(to right, #4A00E0, #8E2DE2);
            color: white;
            border: none;
            padding: 15px 30px;
            border-radius: 10px;
            font-size: 16px;
            font-weight: 600;
            cursor: pointer;
            transition: all 0.3s;
            display: flex;
            align-items: center;
            justify-content: center;
            gap: 10px;
            width: 100%;
        }
        
        .btn:hover {
            transform: translateY(-2px);
            box-shadow: 0 10px 20px rgba(74, 0, 224, 0.3);
        }
        
        .btn:active {
            transform: translateY(0);
        }
        
        .btn-call {
            background: linear-gradient(to right, #00b09b, #96c93d);
        }
        
        .btn-end {
            background: linear-gradient(to right, #ff416c, #ff4b2b);
        }
        
        .btn-small {
            padding: 10px 20px;
            font-size: 14px;
        }
        
        .flex-row {
            display: flex;
            gap: 15px;
            align-items: center;
        }
        
        .flex-row .form-group {
            flex: 1;
            margin-bottom: 0;
        }
        
        .call-controls {
            display: grid;
            grid-template-columns: repeat(3, 1fr);
            gap: 15px;
            margin-top: 20px;
        }
        
        .call-controls .btn {
            width: auto;
        }
        
        .logs {
            background: #1a1a1a;
            color: #00ff00;
            padding: 15px;
            border-radius: 10px;
            font-family: 'Courier New', monospace;
            font-size: 14px;
            height: 200px;
            overflow-y: auto;
            margin-top: 20px;
        }
        
        .log-entry {
            margin-bottom: 5px;
            padding-bottom: 5px;
            border-bottom: 1px solid #333;
        }
        
        .log-time {
            color: #888;
            margin-right: 10px;
        }
        
        .log-success { color: #4CAF50; }
        .log-error { color: #f44336; }
        .log-warning { color: #ff9800; }
        .log-info { color: #2196F3; }
        
        .incoming-call {
            background: linear-gradient(to right, #ff9a9e, #fad0c4);
            animation: incomingCall 2s infinite;
            border: 3px solid #ff416c;
        }
        
        @keyframes incomingCall {
            0% { box-shadow: 0 0 0 0 rgba(255, 65, 108, 0.7); }
            70% { box-shadow: 0 0 0 15px rgba(255, 65, 108, 0); }
            100% { box-shadow: 0 0 0 0 rgba(255, 65, 108, 0); }
        }
        
        .hidden {
            display: none;
        }
        
        .notification {
            position: fixed;
            top: 20px;
            right: 20px;
            padding: 15px 20px;
            border-radius: 10px;
            color: white;
            z-index: 1000;
            animation: slideIn 0.3s ease;
            max-width: 400px;
        }
        
        @keyframes slideIn {
            from { transform: translateX(100%); opacity: 0; }
            to { transform: translateX(0); opacity: 1; }
        }
        
        .notification.success { background: #28a745; }
        .notification.error { background: #dc3545; }
        .notification.info { background: #17a2b8; }
        .notification.warning { background: #ffc107; color: #333; }
        
        @media (max-width: 768px) {
            .call-controls {
                grid-template-columns: 1fr;
            }
            
            .flex-row {
                flex-direction: column;
            }
        }
    </style>
</head>
<body>
    <div class="container">
        <div class="header">
            <h1><i class="fas fa-phone-alt"></i> Береста - Видеозвонки</h1>
            <p>Клиент для тестирования звонков через ваш сервер</p>
        </div>
        
        <div class="status-bar">
            <div class="status-item">
                <div class="status-indicator status-offline" id="serverStatus"></div>
                <span id="serverText">Сервер: проверка...</span>
            </div>
            <div class="status-item">
                <div class="status-indicator status-offline" id="websocketStatus"></div>
                <span id="websocketText">WebSocket: отключен</span>
            </div>
            <div class="status-item">
                <div class="status-indicator status-offline" id="userStatus"></div>
                <span id="userText">Пользователь: не авторизован</span>
            </div>
        </div>
        
        <div class="content">
            <!-- Карта входа -->
            <div class="card" id="loginCard">
                <h2 class="card-title"><i class="fas fa-sign-in-alt"></i> Вход в систему</h2>
                <div class="form-group">
                    <label for="loginEmail">Email</label>
                    <input type="email" id="loginEmail" placeholder="user@example.com" value="test@example.com">
                </div>
                <div class="form-group">
                    <label for="loginName">Имя</label>
                    <input type="text" id="loginName" placeholder="Ваше имя" value="Тестовый пользователь">
                </div>
                <button class="btn" id="loginBtn">
                    <i class="fas fa-sign-in-alt"></i>
                    <span>Войти</span>
                </button>
            </div>
            
            <!-- Карта звонков -->
            <div class="card hidden" id="callCard">
                <h2 class="card-title"><i class="fas fa-phone-alt"></i> Управление звонками</h2>
                
                <div class="form-group">
                    <label for="callType">Тип звонка</label>
                    <select id="callType">
                        <option value="audio">Аудиозвонок</option>
                        <option value="video">Видеозвонок</option>
                    </select>
                </div>
                
                <div class="form-group">
                    <label for="receiverEmail">Email получателя</label>
                    <input type="email" id="receiverEmail" placeholder="friend@example.com" value="alice@example.com">
                </div>
                
                <div class="flex-row">
                    <div class="form-group">
                        <label for="channelName">Имя канала (опционально)</label>
                        <input type="text" id="channelName" placeholder="Оставьте пустым для автогенерации">
                    </div>
                    <button class="btn btn-small" id="generateChannelBtn">
                        <i class="fas fa-random"></i>
                    </button>
                </div>
                
                <div class="call-controls">
                    <button class="btn btn-call" id="startCallBtn">
                        <i class="fas fa-phone"></i>
                        <span>Начать звонок</span>
                    </button>
                    
                    <button class="btn btn-end" id="endCallBtn" disabled>
                        <i class="fas fa-phone-slash"></i>
                        <span>Завершить</span>
                    </button>
                    
                    <button class="btn" id="checkCallsBtn">
                        <i class="fas fa-bell"></i>
                        <span>Проверить звонки</span>
                    </button>
                </div>
            </div>
            
            <!-- Карта активного звонка -->
            <div class="card hidden" id="activeCallCard">
                <h2 class="card-title"><i class="fas fa-phone"></i> Активный звонок</h2>
                <div id="callInfo">
                    <p>Канал: <span id="currentChannel">-</span></p>
                    <p>Тип: <span id="currentCallType">-</span></p>
                    <p>Состояние: <span id="callState">Не активно</span></p>
                    <p>Длительность: <span id="callDuration">00:00</span></p>
                </div>
                
                <div class="call-controls">
                    <button class="btn" id="muteBtn">
                        <i class="fas fa-microphone"></i>
                        <span>Выкл. микрофон</span>
                    </button>
                    
                    <button class="btn" id="videoBtn">
                        <i class="fas fa-video"></i>
                        <span>Выкл. камеру</span>
                    </button>
                    
                    <button class="btn btn-end" id="hangupBtn">
                        <i class="fas fa-phone-slash"></i>
                        <span>Сбросить</span>
                    </button>
                </div>
            </div>
            
            <!-- Карта входящего звонка -->
            <div class="card hidden" id="incomingCallCard">
                <h2 class="card-title"><i class="fas fa-phone-volume"></i> Входящий звонок!</h2>
                <div id="incomingCallInfo">
                    <p>От: <span id="incomingCaller">-</span></p>
                    <p>Канал: <span id="incomingChannel">-</span></p>
                    <p>Тип: <span id="incomingType">-</span></p>
                </div>
                
                <div class="call-controls">
                    <button class="btn btn-call" id="acceptCallBtn">
                        <i class="fas fa-phone"></i>
                        <span>Принять</span>
                    </button>
                    
                    <button class="btn btn-end" id="rejectCallBtn">
                        <i class="fas fa-phone-slash"></i>
                        <span>Отклонить</span>
                    </button>
                </div>
            </div>
            
            <!-- Логи -->
            <div class="card">
                <h2 class="card-title"><i class="fas fa-terminal"></i> Лог событий</h2>
                <div class="logs" id="logContainer">
                    <div class="log-entry">
                        <span class="log-time">00:00:00</span>
                        <span class="log-info">Клиент запущен</span>
                    </div>
                </div>
                <div style="margin-top: 10px; display: flex; gap: 10px;">
                    <button class="btn btn-small" id="clearLogsBtn">
                        <i class="fas fa-trash"></i>
                        <span>Очистить логи</span>
                    </button>
                    <button class="btn btn-small" id="copyLogsBtn">
                        <i class="fas fa-copy"></i>
                        <span>Копировать</span>
                    </button>
                </div>
            </div>
        </div>
    </div>
    
    <div id="notificationContainer"></div>
    
    <!-- Agora SDK -->
    <script src="https://download.agora.io/sdk/release/AgoraRTC_N-4.18.2.js"></script>
    
    <script>
        // Состояние приложения
        const appState = {
            currentUser: null,
            currentCall: null,
            agoraClient: null,
            localStream: null,
            remoteStream: null,
            callTimer: null,
            callStartTime: null,
            isMuted: false,
            isVideoOn: true,
            incomingCall: null,
            logs: []
        };
        
        // DOM элементы
        const elements = {
            // Статус
            serverStatus: document.getElementById('serverStatus'),
            serverText: document.getElementById('serverText'),
            websocketStatus: document.getElementById('websocketStatus'),
            websocketText: document.getElementById('websocketText'),
            userStatus: document.getElementById('userStatus'),
            userText: document.getElementById('userText'),
            
            // Карты
            loginCard: document.getElementById('loginCard'),
            callCard: document.getElementById('callCard'),
            activeCallCard: document.getElementById('activeCallCard'),
            incomingCallCard: document.getElementById('incomingCallCard'),
            
            // Формы
            loginEmail: document.getElementById('loginEmail'),
            loginName: document.getElementById('loginName'),
            callType: document.getElementById('callType'),
            receiverEmail: document.getElementById('receiverEmail'),
            channelName: document.getElementById('channelName'),
            
            // Кнопки
            loginBtn: document.getElementById('loginBtn'),
            startCallBtn: document.getElementById('startCallBtn'),
            endCallBtn: document.getElementById('endCallBtn'),
            checkCallsBtn: document.getElementById('checkCallsBtn'),
            generateChannelBtn: document.getElementById('generateChannelBtn'),
            muteBtn: document.getElementById('muteBtn'),
            videoBtn: document.getElementById('videoBtn'),
            hangupBtn: document.getElementById('hangupBtn'),
            acceptCallBtn: document.getElementById('acceptCallBtn'),
            rejectCallBtn: document.getElementById('rejectCallBtn'),
            clearLogsBtn: document.getElementById('clearLogsBtn'),
            copyLogsBtn: document.getElementById('copyLogsBtn'),
            
            // Информация о звонке
            currentChannel: document.getElementById('currentChannel'),
            currentCallType: document.getElementById('currentCallType'),
            callState: document.getElementById('callState'),
            callDuration: document.getElementById('callDuration'),
            
            // Входящий звонок
            incomingCaller: document.getElementById('incomingCaller'),
            incomingChannel: document.getElementById('incomingChannel'),
            incomingType: document.getElementById('incomingType'),
            
            // Логи
            logContainer: document.getElementById('logContainer'),
            notificationContainer: document.getElementById('notificationContainer')
        };
        
        // Инициализация
        document.addEventListener('DOMContentLoaded', () => {
            log('🚀 Клиент запущен', 'info');
            checkServerStatus();
            
            // Настройка обработчиков событий
            setupEventListeners();
        });
        
        // Настройка обработчиков событий
        function setupEventListeners() {
            // Вход
            elements.loginBtn.addEventListener('click', handleLogin);
            
            // Звонки
            elements.startCallBtn.addEventListener('click', startCall);
            elements.endCallBtn.addEventListener('click', endCall);
            elements.checkCallsBtn.addEventListener('click', checkIncomingCalls);
            elements.generateChannelBtn.addEventListener('click', generateChannelName);
            
            // Управление звонком
            elements.muteBtn.addEventListener('click', toggleMute);
            elements.videoBtn.addEventListener('click', toggleVideo);
            elements.hangupBtn.addEventListener('click', hangupCall);
            
            // Входящие звонки
            elements.acceptCallBtn.addEventListener('click', acceptIncomingCall);
            elements.rejectCallBtn.addEventListener('click', rejectIncomingCall);
            
            // Логи
            elements.clearLogsBtn.addEventListener('click', clearLogs);
            elements.copyLogsBtn.addEventListener('click', copyLogs);
        }
        
        // Проверка статуса сервера
        async function checkServerStatus() {
            try {
                const response = await fetch('/health');
                const data = await response.json();
                
                if (data.success) {
                    elements.serverStatus.className = 'status-indicator status-online';
                    elements.serverText.textContent = `Сервер: ${data.main_server === 'доступен' ? 'доступен' : 'проблемы'}`;
                    
                    if (data.websocket_connected) {
                        elements.websocketStatus.className = 'status-indicator status-online';
                        elements.websocketText.textContent = 'WebSocket: подключен';
                    } else {
                        elements.websocketStatus.className = 'status-indicator status-offline';
                        elements.websocketText.textContent = 'WebSocket: отключен';
                    }
                    
                    if (data.current_user) {
                        elements.userStatus.className = 'status-indicator status-online';
                        elements.userText.textContent = `Пользователь: ${data.current_user}`;
                    }
                }
            } catch (error) {
                elements.serverStatus.className = 'status-indicator status-offline';
                elements.serverText.textContent = 'Сервер: недоступен';
                log('❌ Сервер недоступен', 'error');
            }
            
            // Повторяем проверку каждые 10 секунд
            setTimeout(checkServerStatus, 10000);
        }
        
        // Обработка входа
        async function handleLogin() {
            const email = elements.loginEmail.value.trim();
            const name = elements.loginName.value.trim();
            
            if (!email || !name) {
                showNotification('Введите email и имя', 'error');
                return;
            }
            
            try {
                const response = await fetch('/login', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ email, name })
                });
                
                const data = await response.json();
                
                if (data.success) {
                    appState.currentUser = data.user;
                    
                    // Обновляем UI
                    elements.loginCard.classList.add('hidden');
                    elements.callCard.classList.remove('hidden');
                    
                    elements.userStatus.className = 'status-indicator status-online';
                    elements.userText.textContent = `Пользователь: ${email}`;
                    
                    showNotification('Вход выполнен успешно', 'success');
                    log(`✅ Вход выполнен: ${email}`, 'success');
                    
                    // Запускаем периодическую проверку входящих звонков
                    startIncomingCallChecker();
                    
                } else {
                    showNotification(data.error || 'Ошибка входа', 'error');
                }
            } catch (error) {
                log(`❌ Ошибка входа: ${error}`, 'error');
                showNotification('Ошибка соединения', 'error');
            }
        }
        
        // Начать звонок
        async function startCall() {
            if (!appState.currentUser) {
                showNotification('Сначала выполните вход', 'warning');
                return;
            }
            
            const callType = elements.callType.value;
            const receiverEmail = elements.receiverEmail.value.trim();
            let channelName = elements.channelName.value.trim();
            
            if (!receiverEmail) {
                showNotification('Введите email получателя', 'warning');
                return;
            }
            
            // Генерируем имя канала если не указано
            if (!channelName) {
                channelName = `call_${appState.currentUser.email}_${receiverEmail}_${Date.now()}`;
                elements.channelName.value = channelName;
            }
            
            log(`📞 Начинаем ${callType}-звонок для ${receiverEmail}`, 'info');
            
            try {
                // Шаг 1: Создаем звонок на сервере
                const createResponse = await fetch('/agora/create-call', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({
                        callerEmail: appState.currentUser.email,
                        receiverEmail: receiverEmail,
                        callType: callType,
                        channelName: channelName
                    })
                });
                
                const createData = await createResponse.json();
                
                if (!createData.success) {
                    throw new Error(createData.error || 'Ошибка создания звонка');
                }
                
                log(`✅ Звонок создан: ${channelName}`, 'success');
                
                // Шаг 2: Получаем токен Agora
                const tokenResponse = await fetch('/agora/token', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({
                        channelName: channelName,
                        userId: 0
                    })
                });
                
                const tokenData = await tokenResponse.json();
                
                if (!tokenData.success) {
                    throw new Error(tokenData.error || 'Ошибка получения токена');
                }
                
                log(`✅ Токен получен`, 'success');
                
                // Шаг 3: Отправляем уведомление о звонке
                const notifyResponse = await fetch('/send-call', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({
                        channelName: channelName,
                        callerEmail: appState.currentUser.email,
                        receiverEmail: receiverEmail,
                        callType: callType,
                        callerName: appState.currentUser.name
                    })
                });
                
                const notifyData = await notifyResponse.json();
                
                if (!notifyData.success) {
                    log(`⚠️ Уведомление не отправлено: ${notifyData.error}`, 'warning');
                } else {
                    log(`📨 Уведомление отправлено`, 'success');
                }
                
                // Шаг 4: Подключаемся к Agora
                await connectToAgora(channelName, tokenData.token, tokenData.appId, callType, true);
                
                // Сохраняем информацию о звонке
                appState.currentCall = {
                    channelName: channelName,
                    callType: callType,
                    isInitiator: true,
                    receiver: receiverEmail
                };
                
                // Обновляем UI
                updateCallUI(channelName, callType, 'Соединение...');
                elements.callCard.classList.add('hidden');
                elements.activeCallCard.classList.remove('hidden');
                
                showNotification(`Звонок начат. Ожидание ${receiverEmail}...`, 'success');
                
                // Запускаем таймер звонка
                startCallTimer();
                
            } catch (error) {
                log(`❌ Ошибка начала звонка: ${error}`, 'error');
                showNotification(`Ошибка: ${error.message}`, 'error');
            }
        }
        
        // Подключиться к Agora
        async function connectToAgora(channelName, token, appId, callType, isPublisher = true) {
            try {
                // Создаем клиент Agora
                appState.agoraClient = AgoraRTC.createClient({ mode: "rtc", codec: "vp8" });
                
                // Инициализируем с App ID
                await appState.agoraClient.init(appId);
                
                // Подключаемся к каналу
                const uid = await appState.agoraClient.join(token, channelName, null, appState.currentUser.email);
                log(`✅ Подключен к каналу ${channelName} как ${uid}`, 'success');
                
                // Создаем локальный поток
                appState.localStream = AgoraRTC.createStream({
                    streamID: uid,
                    audio: true,
                    video: callType === 'video',
                    screen: false
                });
                
                // Инициализируем локальный поток
                await new Promise((resolve, reject) => {
                    appState.localStream.init(() => {
                        resolve();
                    }, (err) => {
                        reject(err);
                    });
                });
                
                // Публикуем локальный поток
                await appState.agoraClient.publish(appState.localStream);
                log(`✅ Локальный поток опубликован`, 'success');
                
                // Настраиваем обработчики событий
                setupAgoraEventHandlers();
                
                return true;
                
            } catch (error) {
                log(`❌ Ошибка подключения к Agora: ${error}`, 'error');
                throw error;
            }
        }
        
        // Настроить обработчики событий Agora
        function setupAgoraEventHandlers() {
            if (!appState.agoraClient) return;
            
            // Обработка добавления удаленного потока
            appState.agoraClient.on('stream-added', (evt) => {
                const remoteStream = evt.stream;
                log(`📡 Удаленный поток добавлен: ${remoteStream.getId()}`, 'info');
                
                appState.agoraClient.subscribe(remoteStream, (err) => {
                    if (err) {
                        log(`❌ Ошибка подписки: ${err}`, 'error');
                    }
                });
            });
            
            // Обработка подписки на удаленный поток
            appState.agoraClient.on('stream-subscribed', (evt) => {
                const remoteStream = evt.stream;
                appState.remoteStream = remoteStream;
                
                log(`✅ Подписан на удаленный поток: ${remoteStream.getId()}`, 'success');
                elements.callState.textContent = 'Разговор';
                showNotification('Собеседник подключился!', 'success');
            });
            
            // Обработка удаления потока
            appState.agoraClient.on('stream-removed', (evt) => {
                const remoteStream = evt.stream;
                log(`🗑️ Удаленный поток удален: ${remoteStream.getId()}`, 'info');
                
                if (remoteStream === appState.remoteStream) {
                    appState.remoteStream = null;
                    elements.callState.textContent = 'Собеседник отключился';
                }
            });
            
            // Обработка выхода пользователя
            appState.agoraClient.on('peer-leave', (evt) => {
                log(`👋 Пользователь покинул канал: ${evt.uid}`, 'info');
                elements.callState.textContent = 'Собеседник завершил звонок';
                
                // Автоматически завершаем звонок через 5 секунд
                setTimeout(() => {
                    hangupCall();
                }, 5000);
            });
            
            // Обработка ошибок
            appState.agoraClient.on('error', (err) => {
                log(`💥 Ошибка Agora: ${err.reason || err.message}`, 'error');
                showNotification(`Ошибка соединения: ${err.reason || err.message}`, 'error');
            });
        }
        
        // Завершить звонок
        async function endCall() {
            if (!appState.currentCall) {
                showNotification('Нет активного звонка', 'warning');
                return;
            }
            
            try {
                // Отправляем запрос на завершение звонка
                const response = await fetch('/end-call', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({
                        channelName: appState.currentCall.channelName
                    })
                });
                
                const data = await response.json();
                log(`✅ Запрос на завершение звонка отправлен`, 'info');
                
            } catch (error) {
                log(`⚠️ Ошибка отправки запроса на завершение: ${error}`, 'warning');
            }
            
            // Выполняем локальное завершение
            hangupCall();
        }
        
        // Сбросить звонок
        async function hangupCall() {
            if (!appState.agoraClient && !appState.currentCall) {
                return;
            }
            
            try {
                // Останавливаем таймер
                stopCallTimer();
                
                // Выходим из канала Agora
                if (appState.agoraClient) {
                    await appState.agoraClient.leave();
                    appState.agoraClient = null;
                }
                
                // Останавливаем локальный поток
                if (appState.localStream) {
                    appState.localStream.close();
                    appState.localStream = null;
                }
                
                log(`✅ Звонок завершен`, 'info');
                showNotification('Звонок завершен', 'info');
                
            } catch (error) {
                log(`❌ Ошибка завершения звонка: ${error}`, 'error');
            } finally {
                // Сбрасываем состояние
                appState.currentCall = null;
                appState.remoteStream = null;
                
                // Обновляем UI
                elements.callCard.classList.remove('hidden');
                elements.activeCallCard.classList.add('hidden');
                elements.incomingCallCard.classList.add('hidden');
                
                elements.callState.textContent = 'Не активно';
                elements.callDuration.textContent = '00:00';
            }
        }
        
        // Проверить входящие звонки
        async function checkIncomingCalls() {
            if (!appState.currentUser) {
                showNotification('Сначала выполните вход', 'warning');
                return;
            }
            
            log(`🔍 Проверяем входящие звонки...`, 'info');
            
            try {
                const response = await fetch(`/check-incoming-calls/${appState.currentUser.email}?timeout=10000`);
                const data = await response.json();
                
                if (data.success && data.hasCall) {
                    showIncomingCall(data.call);
                } else {
                    log(`📭 Входящих звонков нет`, 'info');
                    showNotification('Входящих звонков нет', 'info');
                }
            } catch (error) {
                log(`❌ Ошибка проверки звонков: ${error}`, 'error');
            }
        }
        
        // Показать входящий звонок
        function showIncomingCall(callData) {
            appState.incomingCall = callData;
            
            elements.incomingCaller.textContent = callData.callerEmail;
            elements.incomingChannel.textContent = callData.channelName;
            elements.incomingType.textContent = callData.callType === 'audio' ? 'Аудио' : 'Видео';
            
            elements.incomingCallCard.classList.remove('hidden');
            elements.callCard.classList.add('hidden');
            
            log(`📞 Входящий звонок от ${callData.callerEmail}`, 'info');
            showNotification(`Входящий звонок от ${callData.callerEmail}!`, 'success');
        }
        
        // Принять входящий звонок
        async function acceptIncomingCall() {
            if (!appState.incomingCall) {
                return;
            }
            
            const callData = appState.incomingCall;
            
            log(`✅ Принимаем звонок от ${callData.callerEmail}`, 'info');
            
            try {
                // Получаем токен Agora
                const tokenResponse = await fetch('/agora/token', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({
                        channelName: callData.channelName,
                        userId: 0
                    })
                });
                
                const tokenData = await tokenResponse.json();
                
                if (!tokenData.success) {
                    throw new Error(tokenData.error || 'Ошибка получения токена');
                }
                
                // Подключаемся к Agora
                await connectToAgora(callData.channelName, tokenData.token, tokenData.appId, callData.callType, false);
                
                // Сохраняем информацию о звонке
                appState.currentCall = {
                    channelName: callData.channelName,
                    callType: callData.callType,
                    isInitiator: false,
                    caller: callData.callerEmail
                };
                
                // Обновляем UI
                updateCallUI(callData.channelName, callData.callType, 'Разговор');
                elements.incomingCallCard.classList.add('hidden');
                elements.activeCallCard.classList.remove('hidden');
                
                showNotification('Звонок принят!', 'success');
                
                // Запускаем таймер звонка
                startCallTimer();
                
                // Уведомляем о принятии звонка
                await fetch('/accept-call', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({
                        channelName: callData.channelName,
                        userEmail: appState.currentUser.email
                    })
                });
                
            } catch (error) {
                log(`❌ Ошибка принятия звонка: ${error}`, 'error');
                showNotification(`Ошибка: ${error.message}`, 'error');
                
                // Скрываем карточку входящего звонка
                elements.incomingCallCard.classList.add('hidden');
                elements.callCard.classList.remove('hidden');
            }
        }
        
        // Отклонить входящий звонок
        function rejectIncomingCall() {
            if (appState.incomingCall) {
                log(`❌ Звонок от ${appState.incomingCall.callerEmail} отклонен`, 'info');
                showNotification('Звонок отклонен', 'info');
            }
            
            elements.incomingCallCard.classList.add('hidden');
            elements.callCard.classList.remove('hidden');
            appState.incomingCall = null;
        }
        
        // Запустить периодическую проверку входящих звонков
        function startIncomingCallChecker() {
            // Проверяем каждые 30 секунд
            setInterval(async () => {
                if (appState.currentUser && !appState.currentCall && !appState.incomingCall) {
                    try {
                        const response = await fetch(`/check-incoming-calls/${appState.currentUser.email}?timeout=5000`);
                        const data = await response.json();
                        
                        if (data.success && data.hasCall) {
                            showIncomingCall(data.call);
                        }
                    } catch (error) {
                        // Игнорируем ошибки при периодической проверке
                    }
                }
            }, 30000);
        }
        
        // Обновить UI звонка
        function updateCallUI(channelName, callType, state) {
            elements.currentChannel.textContent = channelName;
            elements.currentCallType.textContent = callType === 'audio' ? 'Аудио' : 'Видео';
            elements.callState.textContent = state;
        }
        
        // Запустить таймер звонка
        function startCallTimer() {
            appState.callStartTime = Date.now();
            stopCallTimer();
            
            appState.callTimer = setInterval(() => {
                const duration = Math.floor((Date.now() - appState.callStartTime) / 1000);
                const minutes = Math.floor(duration / 60);
                const seconds = duration % 60;
                elements.callDuration.textContent = `${minutes.toString().padStart(2, '0')}:${seconds.toString().padStart(2, '0')}`;
            }, 1000);
        }
        
        // Остановить таймер звонка
        function stopCallTimer() {
            if (appState.callTimer) {
                clearInterval(appState.callTimer);
                appState.callTimer = null;
            }
        }
        
        // Включить/выключить микрофон
        function toggleMute() {
            if (!appState.localStream) return;
            
            if (appState.isMuted) {
                appState.localStream.unmuteAudio();
                elements.muteBtn.innerHTML = '<i class="fas fa-microphone"></i><span>Выкл. микрофон</span>';
                log('🎤 Микрофон включен', 'info');
            } else {
                appState.localStream.muteAudio();
                elements.muteBtn.innerHTML = '<i class="fas fa-microphone-slash"></i><span>Вкл. микрофон</span>';
                log('🔇 Микрофон выключен', 'info');
            }
            
            appState.isMuted = !appState.isMuted;
        }
        
        // Включить/выключить видео
        function toggleVideo() {
            if (!appState.localStream) return;
            
            if (appState.isVideoOn) {
                appState.localStream.muteVideo();
                elements.videoBtn.innerHTML = '<i class="fas fa-video-slash"></i><span>Вкл. камеру</span>';
                log('📷 Камера выключена', 'info');
            } else {
                appState.localStream.unmuteVideo();
                elements.videoBtn.innerHTML = '<i class="fas fa-video"></i><span>Выкл. камеру</span>';
                log('📹 Камера включена', 'info');
            }
            
            appState.isVideoOn = !appState.isVideoOn;
        }
        
        // Сгенерировать имя канала
        function generateChannelName() {
            if (!appState.currentUser) {
                showNotification('Сначала выполните вход', 'warning');
                return;
            }
            
            const receiverEmail = elements.receiverEmail.value.trim() || 'user';
            const randomId = Math.random().toString(36).substring(2, 10);
            const channelName = `call_${appState.currentUser.email.split('@')[0]}_${receiverEmail.split('@')[0]}_${randomId}`;
            
            elements.channelName.value = channelName;
            log(`🔧 Сгенерировано имя канала: ${channelName}`, 'info');
        }
        
        // Вспомогательные функции
        function log(message, type = 'info') {
            const now = new Date();
            const time = now.toTimeString().split(' ')[0];
            const entry = { time, message, type };
            
            appState.logs.push(entry);
            
            const logEntry = document.createElement('div');
            logEntry.className = 'log-entry';
            logEntry.innerHTML = `
                <span class="log-time">${time}</span>
                <span class="log-${type}">${message}</span>
            `;
            
            elements.logContainer.appendChild(logEntry);
            elements.logContainer.scrollTop = elements.logContainer.scrollHeight;
        }
        
        function clearLogs() {
            appState.logs = [];
            elements.logContainer.innerHTML = '<div class="log-entry"><span class="log-time">00:00:00</span><span class="log-info">Логи очищены</span></div>';
        }
        
        function copyLogs() {
            const logText = appState.logs.map(entry => `[${entry.time}] ${entry.message}`).join('\\n');
            navigator.clipboard.writeText(logText)
                .then(() => showNotification('Логи скопированы', 'success'))
                .catch(() => showNotification('Ошибка копирования', 'error'));
        }
        
        function showNotification(message, type = 'info') {
            const notification = document.createElement('div');
            notification.className = `notification ${type}`;
            notification.innerHTML = `
                <i class="fas ${getNotificationIcon(type)}"></i>
                <span>${message}</span>
            `;
            
            elements.notificationContainer.appendChild(notification);
            
            setTimeout(() => {
                notification.style.animation = 'slideIn 0.3s ease reverse';
                setTimeout(() => notification.remove(), 300);
            }, 5000);
        }
        
        function getNotificationIcon(type) {
            switch (type) {
                case 'success': return 'fa-check-circle';
                case 'error': return 'fa-exclamation-circle';
                case 'warning': return 'fa-exclamation-triangle';
                default: return 'fa-info-circle';
            }
        }
    </script>
</body>
</html>'''
        
        with open('index.html', 'w', encoding='utf-8') as f:
            f.write(html_content)
        
        print("✅ index.html создан")

def run_server(port=LOCAL_PORT):
    """Запуск локального сервера"""
    handler = AgoraHTTPRequestHandler
    
    with socketserver.TCPServer(("", port), handler) as httpd:
        print(f"🚀 Локальный клиент запущен на http://localhost:{port}")
        print(f"🔗 Подключение к серверу: {SERVER_URL}")
        print(f"🔗 WebSocket: {WEBSOCKET_URL}")
        print("\n📞 Доступные эндпоинты:")
        print("  POST /login - Вход пользователя")
        print("  POST /send-call - Отправить звонок")
        print("  POST /agora/create-call - Создать Agora звонок")
        print("  POST /agora/token - Получить токен Agora")
        print("  GET  /check-incoming-calls/{email} - Проверить входящие звонки")
        print("  POST /end-call - Завершить звонок")
        print("  POST /accept-call - Принять звонок")
        print("  GET  /health - Проверка состояния")
        print("\n🌐 Откройте http://localhost:{port} в браузере")
        print("🛑 Нажмите Ctrl+C для остановки")
        
        httpd.serve_forever()

def main():
    """Главная функция"""
    print("=" * 60)
    print("📞 Береста - Клиент для звонков")
    print("=" * 60)
    print(f"⚡ Сервер: {SERVER_URL}")
    
    # Проверяем наличие index.html
    if not os.path.exists("index.html"):
        print("📄 index.html не найден, создаю...")
        AgoraHTTPRequestHandler.create_index_html()
    else:
        print("✅ index.html найден")
    
    # Запускаем сервер
    try:
        run_server(LOCAL_PORT)
    except KeyboardInterrupt:
        print("\n\n👋 Клиент остановлен")
        print("До свидания!")
    except Exception as e:
        print(f"\n❌ Ошибка запуска сервера: {e}")

if __name__ == "__main__":
    main()