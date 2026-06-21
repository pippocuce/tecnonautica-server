const WebSocket = require('ws');
const express = require('express');
const path = require('path');
const { v4: uuidv4 } = require('uuid');

const app = express();
const PORT = process.env.PORT || 3000;

const boats = new Map();
const clients = new Map();

const wss = new WebSocket.Server({ noServer: true });

wss.on('connection', (ws, req) => {
    console.log('New connection from', req.socket.remoteAddress);
    
    ws.on('message', (data) => {
        try {
            const msg = JSON.parse(data);
            handleMessage(ws, msg);
        } catch (e) {
            console.error('Invalid JSON:', e.message);
        }
    });
    
    ws.on('close', () => cleanupConnection(ws));
});

function handleMessage(ws, msg) {
    if (msg.type === 'auth') {
        const { boatId, pin } = msg;
        if (!boatId || !pin) return;
        
        boats.set(boatId, {
            ws: ws,
            pin: pin,
            state: null,
            lastSeen: Date.now()
        });
        
        ws._type = 'boat';
        ws._boatId = boatId;
        
        console.log(`Boat registered: ${boatId}`);
        ws.send(JSON.stringify({ type: 'auth_ok' }));
        return;
    }
    
    if (msg.type === 'client_auth') {
        const { boatId, pin } = msg;
        const boat = boats.get(boatId);
        
        if (!boat) {
            ws.send(JSON.stringify({ type: 'error', message: 'Boat not found' }));
            return;
        }
        
        if (boat.pin !== pin) {
            ws.send(JSON.stringify({ type: 'error', message: 'Invalid PIN' }));
            return;
        }
        
        const clientId = uuidv4();
        clients.set(clientId, {
            ws: ws,
            boatId: boatId,
            authenticated: true
        });
        
        ws._type = 'client';
        ws._clientId = clientId;
        ws._boatId = boatId;
        
        console.log(`Client authenticated for boat: ${boatId}`);
        ws.send(JSON.stringify({ type: 'auth_ok', clientId }));
        
        if (boat.state) {
            ws.send(JSON.stringify({ type: 'state', data: boat.state }));
        }
        return;
    }
    
    if (msg.type === 'state') {
        const boat = boats.get(msg.boatId);
        if (!boat) return;
        
        boat.state = msg.data;
        boat.lastSeen = Date.now();
        
        clients.forEach((client) => {
            if (client.boatId === msg.boatId && client.ws.readyState === WebSocket.OPEN) {
                client.ws.send(JSON.stringify({ type: 'state', data: msg.data }));
            }
        });
        return;
    }
    
    if (msg.type === 'alarm') {
        const boat = boats.get(msg.boatId);
        if (!boat) return;
        
        console.log(`ALARM from ${msg.boatId}: ${msg.alarmType}`);
        
        clients.forEach((client) => {
            if (client.boatId === msg.boatId && client.ws.readyState === WebSocket.OPEN) {
                client.ws.send(JSON.stringify({ 
                    type: 'alarm', 
                    alarmType: msg.alarmType,
                    alarmData: msg.alarmData 
                }));
            }
        });
        return;
    }
    
    if (msg.type === 'cmd') {
        const client = findClientByWs(ws);
        if (!client) return;
        
        const boat = boats.get(client.boatId);
        if (!boat || !boat.ws || boat.ws.readyState !== WebSocket.OPEN) {
            ws.send(JSON.stringify({ type: 'error', message: 'Boat offline' }));
            return;
        }
        
        boat.ws.send(JSON.stringify({
            type: 'cmd',
            machine: msg.machine,
            address: msg.address,
            command: msg.command,
            value: msg.value || ''
        }));
        
        ws.send(JSON.stringify({ type: 'cmd_sent' }));
        return;
    }
}

function findClientByWs(ws) {
    for (const [id, client] of clients) {
        if (client.ws === ws) return client;
    }
    return null;
}

function cleanupConnection(ws) {
    if (ws._type === 'boat' && ws._boatId) {
        console.log(`Boat disconnected: ${ws._boatId}`);
        boats.delete(ws._boatId);
    }
    if (ws._type === 'client' && ws._clientId) {
        clients.delete(ws._clientId);
    }
}

app.use(express.static(path.join(__dirname, 'public')));

app.get('/', (req, res) => {
    res.sendFile(path.join(__dirname, 'public', 'index.html'));
});

const server = app.listen(PORT, () => {
    console.log(`Server running on port ${PORT}`);
});

server.on('upgrade', (request, socket, head) => {
    wss.handleUpgrade(request, socket, head, (ws) => {
        wss.emit('connection', ws, request);
    });
});