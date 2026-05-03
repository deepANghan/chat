import type WebSocket from "ws";
import { WebSocketServer } from "ws";

const wss = new WebSocketServer({ port: 8080 });

type Message =
    | { type: "createRoom" }
    | { type: "joinRoom"; payload: { roomId: string } }
    | { type: "leaveRoom"; payload: { roomId: string } }
    | { type: "message"; payload: { roomId: string; text: string } };

const clients = new Map<WebSocket, Set<string>>();

const rooms = new Map<string, Set<WebSocket>>();

wss.on("listening", () => {
    console.log("Server Started on Port 8080");
});

wss.on("connection", (ws: WebSocket) => {
    console.log("Client Connected");

    clients.set(ws, new Set());

    ws.on("message", (data) => {
        let parsed: Message;

        try {
            parsed = JSON.parse(data.toString());
        } catch {
            ws.send(JSON.stringify({ type: "error", payload: "Invalid JSON" }));
            return;
        }

        if (parsed.type === "createRoom") {
            const id = Math.random().toString(36).substring(2, 9);

            rooms.set(id, new Set([ws]));
            clients.get(ws)!.add(id);

            ws.send(JSON.stringify({ type: "roomCreated", payload: { roomId: id } }));
        }

        if (parsed.type === "joinRoom") {
            const { roomId } = parsed.payload;

            if (!rooms.has(roomId)) {
                ws.send(JSON.stringify({ type: "roomNotFound", payload: { roomId } }));
                return;
            }

            rooms.get(roomId)!.add(ws);
            clients.get(ws)!.add(roomId);

            ws.send(JSON.stringify({ type: "roomJoined", payload: { roomId } }));
        }

        if (parsed.type === "message") {
            const { roomId, text } = parsed.payload;

            if (!rooms.has(roomId)) return;

            rooms.get(roomId)!.forEach((client) => {
                if (client !== ws && client.readyState === client.OPEN) {
                    client.send(
                        JSON.stringify({
                            type: "message",
                            payload: { roomId, text },
                        })
                    );
                }
            });
        }

        if (parsed.type === "leaveRoom") {
            const { roomId } = parsed.payload;

            rooms.get(roomId)?.delete(ws);
            clients.get(ws)?.delete(roomId);
        }
    });

    ws.on("close", () => {
        console.log("Client Disconnected");

        const joinedRooms = clients.get(ws);

        if (joinedRooms) {
            for (const roomId of joinedRooms) {
                rooms.get(roomId)?.delete(ws);

                if (rooms.get(roomId)?.size === 0) {
                    rooms.delete(roomId);
                }
            }
        }

        clients.delete(ws);
    });
});

// GRACEFUL SHUTDOWN
process.on("SIGINT", () => {
    console.log("Server Stopped");

    for (const ws of clients.keys()) {
        ws.close();
    }

    process.exit(0);
});