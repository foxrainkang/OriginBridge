"""
OriginBridge Server
중앙 웹서버: 브라우저 ↔ 로컬 에이전트 중계
"""
import asyncio
import json
import uuid
import tempfile
import os
from typing import Dict, Optional
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, UploadFile, File, Form, HTTPException
from fastapi.staticfiles import StaticFiles
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.middleware.cors import CORSMiddleware

app = FastAPI(title="OriginBridge")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# 연결된 에이전트 관리: {agent_id: WebSocket}
agents: Dict[str, WebSocket] = {}

# 대기 중인 응답: {request_id: asyncio.Future}
pending: Dict[str, asyncio.Future] = {}


# ──────────────────────────────────────────────
# 에이전트 WebSocket 엔드포인트
# ──────────────────────────────────────────────
@app.websocket("/ws/agent/{agent_id}")
async def agent_ws(websocket: WebSocket, agent_id: str):
    await websocket.accept()
    agents[agent_id] = websocket
    print(f"[+] Agent connected: {agent_id}")

    try:
        while True:
            raw = await websocket.receive_text()
            msg = json.loads(raw)

            request_id = msg.get("request_id")
            if request_id and request_id in pending:
                future = pending.pop(request_id)
                if not future.done():
                    future.set_result(msg)

    except WebSocketDisconnect:
        agents.pop(agent_id, None)
        print(f"[-] Agent disconnected: {agent_id}")


# ──────────────────────────────────────────────
# 브라우저용 API
# ──────────────────────────────────────────────
@app.get("/api/agents")
async def list_agents():
    """연결된 에이전트 목록"""
    return {"agents": list(agents.keys())}


@app.post("/api/run")
async def run_job(
    agent_id: str = Form(...),
    job_type: str = Form(...),
    files: list[UploadFile] = File(...),
):
    """파일 업로드 + 작업 실행 요청"""
    if agent_id not in agents:
        raise HTTPException(status_code=404, detail="Agent not connected")

    # 파일 내용 읽기
    file_data = []
    for f in files:
        content = await f.read()
        file_data.append({
            "filename": f.filename,
            "content": content.decode("utf-8", errors="replace"),
        })

    request_id = str(uuid.uuid4())
    loop = asyncio.get_event_loop()
    future = loop.create_future()
    pending[request_id] = future

    # 에이전트에 명령 전송
    await agents[agent_id].send_text(json.dumps({
        "request_id": request_id,
        "job_type": job_type,
        "files": file_data,
    }))

    # 최대 120초 대기
    try:
        result = await asyncio.wait_for(future, timeout=120)
        return JSONResponse(result)
    except asyncio.TimeoutError:
        pending.pop(request_id, None)
        raise HTTPException(status_code=504, detail="Agent timeout")


# ──────────────────────────────────────────────
# 프론트엔드 서빙
# ──────────────────────────────────────────────
@app.get("/")
async def index():
    with open("index.html", encoding="utf-8") as f:
        return HTMLResponse(f.read())
