from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
from typing import Dict, Set, List
import json
import os
from datetime import datetime
from pathlib import Path
import asyncio
from threading import Lock

app = FastAPI()

# สร้าง directory สำหรับเก็บ logs
LOGS_DIR = Path("websocket_logs")
LOGS_DIR.mkdir(exist_ok=True)

class LogManager:
    """จัดการการเก็บ log ลงไฟล์ JSON"""
    def __init__(self, logs_dir: Path = LOGS_DIR):
        self.logs_dir = logs_dir
        self.file_lock = Lock()
        
    def get_log_filename(self, room: str, date: datetime = None) -> Path:
        """สร้างชื่อไฟล์ log แยกตาม room และวันที่"""
        if date is None:
            date = datetime.now()
        date_str = date.strftime("%Y-%m-%d")
        filename = f"room_{room}_{date_str}.json"
        return self.logs_dir / filename
    
    def save_log_entry(self, room: str, entry: dict):
        """บันทึก log entry ลงไฟล์"""
        with self.file_lock:
            log_file = self.get_log_filename(room)
            
            # อ่าน logs เก่า (ถ้ามี)
            logs = []
            if log_file.exists():
                try:
                    with open(log_file, 'r', encoding='utf-8') as f:
                        logs = json.load(f)
                except (json.JSONDecodeError, IOError):
                    logs = []
            
            # เพิ่ม entry ใหม่
            logs.append(entry)
            
            # เขียนกลับลงไฟล์
            with open(log_file, 'w', encoding='utf-8') as f:
                json.dump(logs, f, ensure_ascii=False, indent=2)
    
    def get_room_logs(self, room: str, date: datetime = None, limit: int = None) -> List[dict]:
        """อ่าน logs ของ room"""
        log_file = self.get_log_filename(room, date)
        
        if not log_file.exists():
            return []
        
        try:
            with open(log_file, 'r', encoding='utf-8') as f:
                logs = json.load(f)
                if limit:
                    return logs[-limit:]  # คืนแค่ logs ล่าสุดตาม limit
                return logs
        except (json.JSONDecodeError, IOError):
            return []
    
    def get_all_room_logs(self, room: str) -> List[dict]:
        """อ่าน logs ทั้งหมดของ room (จากทุกไฟล์)"""
        all_logs = []
        room_files = self.logs_dir.glob(f"room_{room}_*.json")
        
        for file_path in sorted(room_files):
            try:
                with open(file_path, 'r', encoding='utf-8') as f:
                    logs = json.load(f)
                    all_logs.extend(logs)
            except (json.JSONDecodeError, IOError):
                continue
        
        return all_logs

# ConnectionManager จัดการการเชื่อมต่อของ clients ในแต่ละ room
class ConnectionManager:
    def __init__(self):
        # Dictionary เก็บ set ของ WebSocket connections สำหรับแต่ละ room
        self.active_connections: Dict[str, Set[WebSocket]] = {}
        self.log_manager = LogManager()

    async def connect(self, websocket: WebSocket, room: str):
        """เชื่อมต่อ client เข้า room"""
        await websocket.accept()
        if room not in self.active_connections:
            self.active_connections[room] = set()
        self.active_connections[room].add(websocket)
        print(f"Client connected to room: {room}")
        
        # สร้าง log entry
        log_entry = {
            "timestamp": datetime.now().isoformat(),
            "type": "user_joined",
            "room": room,
            "message": f"A new user joined room {room}",
            "active_users": len(self.active_connections[room])
        }
        
        # บันทึก log
        self.log_manager.save_log_entry(room, log_entry)
        
        # แจ้งให้ทุกคนใน room รู้ว่ามีคนเข้ามาใหม่
        await self.broadcast(room, {
            "type": "user_joined",
            "message": f"A new user joined room {room}",
            "room": room,
            "timestamp": log_entry["timestamp"]
        }, save_log=False)  # ไม่ save log ซ้ำ

    def disconnect(self, websocket: WebSocket, room: str):
        """ตัดการเชื่อมต่อ client ออกจาก room"""
        if room in self.active_connections:
            self.active_connections[room].discard(websocket)
            active_users = len(self.active_connections[room])
            if active_users == 0:
                del self.active_connections[room]
            
            print(f"Client disconnected from room: {room}")
            
            # สร้าง log entry
            log_entry = {
                "timestamp": datetime.now().isoformat(),
                "type": "user_left",
                "room": room,
                "message": f"A user left room {room}",
                "active_users": active_users
            }
            
            # บันทึก log
            self.log_manager.save_log_entry(room, log_entry)

    async def send_personal_message(self, message: str, websocket: WebSocket):
        """ส่งข้อความไปยัง client คนเดียว"""
        await websocket.send_text(message)

    async def broadcast(self, room: str, message: dict, save_log: bool = True):
        """ส่งข้อความไปยังทุก client ใน room"""
        if room in self.active_connections:
            # เพิ่ม timestamp ถ้ายังไม่มี
            if "timestamp" not in message:
                message["timestamp"] = datetime.now().isoformat()
            
            # บันทึก log ถ้าต้องการ
            if save_log:
                log_entry = {
                    "timestamp": message["timestamp"],
                    "type": message.get("type", "message"),
                    "room": room,
                    "sender": message.get("sender", "Anonymous"),
                    "message": message.get("message", ""),
                    "data": message
                }
                self.log_manager.save_log_entry(room, log_entry)
            
            # แปลง dict เป็น JSON string
            message_json = json.dumps(message, ensure_ascii=False)
            # สร้าง set ของ connections ที่ต้องการลบ (กรณีที่ส่งไม่สำเร็จ)
            disconnected = set()
            
            for connection in self.active_connections[room]:
                try:
                    await connection.send_text(message_json)
                except:
                    # ถ้าส่งไม่สำเร็จ แสดงว่า connection นั้นขาดแล้ว
                    disconnected.add(connection)
            
            # ลบ connections ที่ขาดออก
            for conn in disconnected:
                self.active_connections[room].discard(conn)

    def get_room_info(self, room: str) -> dict:
        """ดูข้อมูลของ room"""
        if room in self.active_connections:
            return {
                "room": room,
                "active_users": len(self.active_connections[room])
            }
        return {"room": room, "active_users": 0}

    def get_all_rooms(self) -> list:
        """ดูรายการ rooms ทั้งหมดที่มีอยู่"""
        return [
            {
                "room": room,
                "active_users": len(connections)
            }
            for room, connections in self.active_connections.items()
        ]
    
    def get_room_history(self, room: str, limit: int = 50) -> List[dict]:
        """ดูประวัติข้อความใน room"""
        # ดึง logs ของวันนี้
        today_logs = self.log_manager.get_room_logs(room, limit=limit)
        
        # ถ้ายังไม่พอ ดึงจากวันก่อนหน้าด้วย
        if len(today_logs) < limit:
            all_logs = self.log_manager.get_all_room_logs(room)
            return all_logs[-limit:] if all_logs else []
        
        return today_logs


# สร้าง instance ของ ConnectionManager
manager = ConnectionManager()


@app.get("/")
async def get():
    """หน้า HTML สำหรับทดสอบ WebSocket"""
    html = """
    <!DOCTYPE html>
    <html>
    <head>
        <title>WebSocket Room Chat</title>
        <style>
            body {
                font-family: Arial, sans-serif;
                max-width: 900px;
                margin: 50px auto;
                padding: 20px;
            }
            .container {
                border: 1px solid #ddd;
                padding: 20px;
                border-radius: 5px;
            }
            input, button {
                padding: 10px;
                margin: 5px;
                font-size: 16px;
            }
            #messages {
                border: 1px solid #ccc;
                height: 400px;
                overflow-y: scroll;
                padding: 10px;
                margin: 20px 0;
                background-color: #f9f9f9;
            }
            .message {
                margin: 5px 0;
                padding: 8px;
                border-radius: 4px;
            }
            .system-message {
                color: #666;
                font-style: italic;
                background-color: #f0f0f0;
            }
            .user-message {
                color: #000;
                background-color: #e3f2fd;
            }
            #status {
                padding: 10px;
                margin: 10px 0;
                border-radius: 3px;
            }
            .connected {
                background-color: #d4edda;
                color: #155724;
            }
            .disconnected {
                background-color: #f8d7da;
                color: #721c24;
            }
            .timestamp {
                font-size: 11px;
                color: #999;
                margin-right: 5px;
            }
            .controls {
                display: flex;
                gap: 10px;
                margin-bottom: 10px;
            }
            #historyBtn {
                background-color: #6c757d;
                color: white;
                border: none;
                cursor: pointer;
            }
            #historyBtn:hover {
                background-color: #5a6268;
            }
        </style>
    </head>
    <body>
        <div class="container">
            <h1>WebSocket Room Chat with Logging</h1>
            
            <div class="controls">
                <input type="text" id="roomInput" placeholder="Enter room name" value="general">
                <button onclick="connect()">Connect to Room</button>
                <button onclick="disconnect()">Disconnect</button>
                <button id="historyBtn" onclick="loadHistory()">Load History</button>
            </div>
            
            <div id="status" class="disconnected">Disconnected</div>
            
            <div id="messages"></div>
            
            <div>
                <input type="text" id="usernameInput" placeholder="Your name" value="User" style="width: 20%;">
                <input type="text" id="messageInput" placeholder="Type a message..." style="width: 50%;">
                <button onclick="sendMessage()">Send</button>
            </div>
        </div>

        <script>
            let ws = null;
            let currentRoom = null;

            function connect() {
                const room = document.getElementById('roomInput').value;
                if (!room) {
                    alert('Please enter a room name');
                    return;
                }
                
                if (ws) {
                    ws.close();
                }
                
                // Clear messages
                document.getElementById('messages').innerHTML = '';
                
                currentRoom = room;
                ws = new WebSocket(`ws://localhost:8000/ws/${room}`);
                
                ws.onopen = function(event) {
                    const status = document.getElementById('status');
                    status.textContent = `Connected to room: ${currentRoom}`;
                    status.className = 'connected';
                };
                
                ws.onmessage = function(event) {
                    const messages = document.getElementById('messages');
                    const messageDiv = document.createElement('div');
                    
                    try {
                        const data = JSON.parse(event.data);
                        const timestamp = data.timestamp ? new Date(data.timestamp).toLocaleTimeString() : new Date().toLocaleTimeString();
                        
                        if (data.type === 'user_joined' || data.type === 'user_left') {
                            messageDiv.className = 'message system-message';
                            messageDiv.innerHTML = `<span class="timestamp">[${timestamp}]</span> ${data.message}`;
                        } else {
                            messageDiv.className = 'message user-message';
                            messageDiv.innerHTML = `<span class="timestamp">[${timestamp}]</span> <strong>${data.sender || 'Anonymous'}:</strong> ${data.message}`;
                        }
                    } catch (e) {
                        messageDiv.className = 'message user-message';
                        messageDiv.textContent = event.data;
                    }
                    
                    messages.appendChild(messageDiv);
                    messages.scrollTop = messages.scrollHeight;
                };
                
                ws.onclose = function(event) {
                    const status = document.getElementById('status');
                    status.textContent = 'Disconnected';
                    status.className = 'disconnected';
                    currentRoom = null;
                };
                
                ws.onerror = function(error) {
                    console.error('WebSocket error:', error);
                    alert('WebSocket error occurred');
                };
            }

            function disconnect() {
                if (ws) {
                    ws.close();
                    ws = null;
                }
            }

            function sendMessage() {
                const input = document.getElementById('messageInput');
                const usernameInput = document.getElementById('usernameInput');
                const message = input.value;
                const username = usernameInput.value || 'Anonymous';
                
                if (message && ws && ws.readyState === WebSocket.OPEN) {
                    const data = {
                        message: message,
                        sender: username
                    };
                    ws.send(JSON.stringify(data));
                    input.value = '';
                }
            }

            async function loadHistory() {
                const room = document.getElementById('roomInput').value;
                if (!room) {
                    alert('Please enter a room name');
                    return;
                }
                
                try {
                    const response = await fetch(`/rooms/${room}/history?limit=20`);
                    const history = await response.json();
                    
                    const messages = document.getElementById('messages');
                    messages.innerHTML = '<div class="system-message">--- Loading History ---</div>';
                    
                    history.forEach(entry => {
                        const messageDiv = document.createElement('div');
                        const timestamp = new Date(entry.timestamp).toLocaleTimeString();
                        
                        if (entry.type === 'user_joined' || entry.type === 'user_left') {
                            messageDiv.className = 'message system-message';
                            messageDiv.innerHTML = `<span class="timestamp">[${timestamp}]</span> ${entry.message}`;
                        } else if (entry.type === 'message') {
                            messageDiv.className = 'message user-message';
                            messageDiv.innerHTML = `<span class="timestamp">[${timestamp}]</span> <strong>${entry.sender}:</strong> ${entry.message}`;
                        }
                        
                        messages.appendChild(messageDiv);
                    });
                    
                    messages.innerHTML += '<div class="system-message">--- End of History ---</div>';
                    messages.scrollTop = messages.scrollHeight;
                    
                } catch (error) {
                    console.error('Error loading history:', error);
                    alert('Failed to load history');
                }
            }

            // ส่งข้อความเมื่อกด Enter
            document.getElementById('messageInput').addEventListener('keypress', function(e) {
                if (e.key === 'Enter') {
                    sendMessage();
                }
            });
        </script>
    </body>
    </html>
    """
    return HTMLResponse(content=html)


@app.websocket("/ws/{room}")
async def websocket_endpoint(websocket: WebSocket, room: str):
    """WebSocket endpoint สำหรับการเชื่อมต่อเข้า room"""
    await manager.connect(websocket, room)
    try:
        while True:
            # รับข้อความจาก client
            data = await websocket.receive_text()
            
            try:
                # พยายาม parse JSON
                message_data = json.loads(data)
            except json.JSONDecodeError:
                # ถ้า parse ไม่ได้ ให้ใช้เป็น string ธรรมดา
                message_data = {"message": data}
            
            # เพิ่ม room info
            message_data["room"] = room
            
            # Broadcast ข้อความไปยังทุกคนใน room (พร้อมบันทึก log)
            await manager.broadcast(room, message_data)
            
    except WebSocketDisconnect:
        manager.disconnect(websocket, room)
        await manager.broadcast(room, {
            "type": "user_left",
            "message": f"A user left room {room}",
            "room": room
        })


@app.get("/rooms")
async def get_rooms():
    """API endpoint สำหรับดูรายการ rooms ทั้งหมด"""
    return manager.get_all_rooms()


@app.get("/rooms/{room}")
async def get_room_info(room: str):
    """API endpoint สำหรับดูข้อมูลของ room เฉพาะ"""
    return manager.get_room_info(room)


@app.get("/rooms/{room}/history")
async def get_room_history(room: str, limit: int = 50):
    """API endpoint สำหรับดูประวัติข้อความใน room"""
    return manager.get_room_history(room, limit)


@app.get("/rooms/{room}/logs")
async def get_room_logs(room: str, date: str = None):
    """API endpoint สำหรับดู logs ของ room จากไฟล์ JSON
    
    Parameters:
    - room: ชื่อ room
    - date: วันที่ในรูปแบบ YYYY-MM-DD (ถ้าไม่ระบุจะใช้วันนี้)
    """
    if date:
        try:
            log_date = datetime.strptime(date, "%Y-%m-%d")
        except ValueError:
            return {"error": "Invalid date format. Use YYYY-MM-DD"}
    else:
        log_date = None
    
    logs = manager.log_manager.get_room_logs(room, log_date)
    return {
        "room": room,
        "date": date or datetime.now().strftime("%Y-%m-%d"),
        "total_entries": len(logs),
        "logs": logs
    }


@app.get("/logs/all")
async def get_all_logs():
    """API endpoint สำหรับดูรายการไฟล์ log ทั้งหมด"""
    log_files = []
    for file_path in LOGS_DIR.glob("*.json"):
        file_stat = file_path.stat()
        log_files.append({
            "filename": file_path.name,
            "size_bytes": file_stat.st_size,
            "modified": datetime.fromtimestamp(file_stat.st_mtime).isoformat()
        })
    
    return {
        "logs_directory": str(LOGS_DIR),
        "total_files": len(log_files),
        "files": sorted(log_files, key=lambda x: x["modified"], reverse=True)
    }


if __name__ == "__main__":
    import uvicorn
    # รัน server
    uvicorn.run(app, host="0.0.0.0", port=8000)