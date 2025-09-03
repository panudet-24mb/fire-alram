from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
from typing import Dict, Set
import json

app = FastAPI()

# ConnectionManager จัดการการเชื่อมต่อของ clients ในแต่ละ room
class ConnectionManager:
    def __init__(self):
        # Dictionary เก็บ set ของ WebSocket connections สำหรับแต่ละ room
        self.active_connections: Dict[str, Set[WebSocket]] = {}

    async def connect(self, websocket: WebSocket, room: str):
        """เชื่อมต่อ client เข้า room"""
        await websocket.accept()
        if room not in self.active_connections:
            self.active_connections[room] = set()
        self.active_connections[room].add(websocket)
        print(f"Client connected to room: {room}")
        # แจ้งให้ทุกคนใน room รู้ว่ามีคนเข้ามาใหม่
        await self.broadcast(room, {
            "type": "user_joined",
            "message": f"A new user joined room {room}",
            "room": room
        })

    def disconnect(self, websocket: WebSocket, room: str):
        """ตัดการเชื่อมต่อ client ออกจาก room"""
        if room in self.active_connections:
            self.active_connections[room].discard(websocket)
            if len(self.active_connections[room]) == 0:
                del self.active_connections[room]
        print(f"Client disconnected from room: {room}")

    async def send_personal_message(self, message: str, websocket: WebSocket):
        """ส่งข้อความไปยัง client คนเดียว"""
        await websocket.send_text(message)

    async def broadcast(self, room: str, message: dict):
        """ส่งข้อความไปยังทุก client ใน room"""
        if room in self.active_connections:
            # แปลง dict เป็น JSON string
            message_json = json.dumps(message)
            # สร้าง list ของ connections ที่ต้องการลบ (กรณีที่ส่งไม่สำเร็จ)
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
                max-width: 800px;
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
                height: 300px;
                overflow-y: scroll;
                padding: 10px;
                margin: 20px 0;
                background-color: #f9f9f9;
            }
            .message {
                margin: 5px 0;
                padding: 5px;
            }
            .system-message {
                color: #666;
                font-style: italic;
            }
            .user-message {
                color: #000;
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
        </style>
    </head>
    <body>
        <div class="container">
            <h1>WebSocket Room Chat</h1>
            
            <div>
                <input type="text" id="roomInput" placeholder="Enter room name" value="general">
                <button onclick="connect()">Connect to Room</button>
                <button onclick="disconnect()">Disconnect</button>
            </div>
            
            <div id="status" class="disconnected">Disconnected</div>
            
            <div id="messages"></div>
            
            <div>
                <input type="text" id="messageInput" placeholder="Type a message..." style="width: 60%;">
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
                
                currentRoom = room;
                ws = new WebSocket(`ws://localhost:8000/ws/${room}`);
                
                ws.onopen = function(event) {
                    const status = document.getElementById('status');
                    status.textContent = `Connected to room: ${currentRoom}`;
                    status.className = 'connected';
                };
                
                ws.onmessage = function(event) {
                    const messages = document.getElementById('messages');
                    const message = document.createElement('div');
                    
                    try {
                        const data = JSON.parse(event.data);
                        if (data.type === 'user_joined' || data.type === 'user_left') {
                            message.className = 'message system-message';
                            message.textContent = data.message;
                        } else {
                            message.className = 'message user-message';
                            const time = new Date().toLocaleTimeString();
                            message.textContent = `[${time}] ${data.sender || 'Anonymous'}: ${data.message}`;
                        }
                    } catch (e) {
                        message.className = 'message user-message';
                        message.textContent = event.data;
                    }
                    
                    messages.appendChild(message);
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
                const message = input.value;
                
                if (message && ws && ws.readyState === WebSocket.OPEN) {
                    const data = {
                        message: message,
                        sender: 'User'
                    };
                    ws.send(JSON.stringify(data));
                    input.value = '';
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
            
            # Broadcast ข้อความไปยังทุกคนใน room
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


if __name__ == "__main__":
    import uvicorn
    # รัน server
    uvicorn.run(app, host="0.0.0.0", port=8000)