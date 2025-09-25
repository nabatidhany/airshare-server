import express from 'express';
import { createServer } from 'http';
import { Server } from 'socket.io';
import cors from 'cors';
import { v4 as uuidv4 } from 'uuid';
import os from 'os';

const app = express();
const server = createServer(app);
const io = new Server(server, {
  cors: {
    origin: ["http://localhost:5173", "http://localhost:5174", "http://10.91.187.251:5173"], // Vite dev server
    methods: ["GET", "POST"]
  }
});

const PORT = process.env.PORT || 3001;

// Store connected devices
const connectedDevices = new Map();
const deviceRooms = new Map(); // Map device to room (network)

// Middleware
app.use(cors());
app.use(express.json());

// Get local network info
function getLocalNetworkInfo() {
  const interfaces = os.networkInterfaces();
  const networks = [];
  
  for (const name of Object.keys(interfaces)) {
    for (const net of interfaces[name]) {
      // Skip over non-IPv4 and internal (i.e. 127.0.0.1) addresses
      if (net.family === 'IPv4' && !net.internal) {
        networks.push({
          interface: name,
          address: net.address,
          netmask: net.netmask,
          subnet: getSubnet(net.address, net.netmask)
        });
      }
    }
  }
  
  return networks;
}

function getSubnet(ip, netmask) {
  const ipParts = ip.split('.').map(Number);
  const maskParts = netmask.split('.').map(Number);
  
  const subnet = ipParts.map((part, index) => part & maskParts[index]).join('.');
  return subnet;
}

// Socket.IO connection handling
io.on('connection', (socket) => {
  console.log(`Device connected: ${socket.id}`);
  
  // Handle device registration
  socket.on('register-device', (deviceInfo) => {
    // Remove any existing device with the same name to prevent duplicates
    for (const [existingSocketId, existingDevice] of connectedDevices.entries()) {
      if (existingDevice.name === deviceInfo.name && existingSocketId !== socket.id) {
        console.log(`Removing duplicate device: ${existingDevice.name} (${existingSocketId})`);
        
        const existingRoom = deviceRooms.get(existingSocketId);
        if (existingRoom) {
          io.to(existingRoom).emit('device-left', {
            deviceId: existingSocketId,
            deviceName: existingDevice.name
          });
        }
        
        connectedDevices.delete(existingSocketId);
        deviceRooms.delete(existingSocketId);
        break;
      }
    }
    
    const device = {
      id: socket.id,
      socketId: socket.id,
      name: deviceInfo.name || `Device-${socket.id.substr(0, 6)}`,
      platform: deviceInfo.platform || 'Unknown',
      ipAddress: socket.handshake.address,
      lastSeen: new Date(),
      ...deviceInfo
    };
    
    connectedDevices.set(socket.id, device);
    
    // Determine network room based on IP address
    const networks = getLocalNetworkInfo();
    let deviceRoom = 'default';
    
    for (const network of networks) {
      if (device.ipAddress.startsWith(network.subnet.split('.').slice(0, 3).join('.'))) {
        deviceRoom = network.subnet;
        break;
      }
    }
    
    deviceRooms.set(socket.id, deviceRoom);
    socket.join(deviceRoom);
    
    console.log(`Device registered: ${device.name} (${device.platform}) in room ${deviceRoom}`);
    
    // Send current device list to the new device
    const roomDevices = Array.from(connectedDevices.values())
      .filter(d => deviceRooms.get(d.socketId) === deviceRoom && d.socketId !== socket.id);
    
    socket.emit('devices-updated', roomDevices);
    
    // Notify other devices in the same room
    socket.to(deviceRoom).emit('device-joined', device);
  });
  
  // Handle WebRTC signaling
  socket.on('webrtc-offer', (data) => {
    console.log(`WebRTC offer from ${socket.id} to ${data.targetId}`);
    socket.to(data.targetId).emit('webrtc-offer', {
      offer: data.offer,
      senderId: socket.id,
      senderInfo: connectedDevices.get(socket.id)
    });
  });
  
  socket.on('webrtc-answer', (data) => {
    console.log(`WebRTC answer from ${socket.id} to ${data.targetId}`);
    socket.to(data.targetId).emit('webrtc-answer', {
      answer: data.answer,
      senderId: socket.id
    });
  });
  
  socket.on('webrtc-ice-candidate', (data) => {
    socket.to(data.targetId).emit('webrtc-ice-candidate', {
      candidate: data.candidate,
      senderId: socket.id
    });
  });
  
  // Handle file transfer requests
  socket.on('file-transfer-request', (data) => {
    console.log(`File transfer request from ${socket.id} to ${data.targetId}`);
    const senderDevice = connectedDevices.get(socket.id);
    
    socket.to(data.targetId).emit('file-transfer-request', {
      senderId: socket.id,
      senderName: senderDevice?.name || 'Unknown Device',
      fileName: data.fileName,
      fileSize: data.fileSize,
      fileType: data.fileType,
      requestId: data.requestId
    });
  });
  
  socket.on('file-transfer-response', (data) => {
    console.log(`File transfer response from ${socket.id}: ${data.accepted ? 'accepted' : 'declined'}`);
    // Find the original sender by looking through connected devices
    const targetId = data.targetId || data.senderId;
    if (targetId) {
      socket.to(targetId).emit('file-transfer-response', {
        accepted: data.accepted,
        requestId: data.requestId,
        responderId: socket.id
      });
    }
  });
  
  // Handle device updates (name change, etc.)
  socket.on('update-device-info', (deviceInfo) => {
    const device = connectedDevices.get(socket.id);
    if (device) {
      Object.assign(device, deviceInfo, { lastSeen: new Date() });
      connectedDevices.set(socket.id, device);
      
      const deviceRoom = deviceRooms.get(socket.id);
      if (deviceRoom) {
        socket.to(deviceRoom).emit('device-updated', device);
      }
    }
  });
  
  // Handle heartbeat
  socket.on('heartbeat', () => {
    const device = connectedDevices.get(socket.id);
    if (device) {
      device.lastSeen = new Date();
      connectedDevices.set(socket.id, device);
    }
  });
  
  // Handle disconnection
  socket.on('disconnect', () => {
    console.log(`Device disconnected: ${socket.id}`);
    
    const deviceRoom = deviceRooms.get(socket.id);
    const device = connectedDevices.get(socket.id);
    
    if (deviceRoom && device) {
      socket.to(deviceRoom).emit('device-left', {
        deviceId: socket.id,
        deviceName: device.name
      });
    }
    
    connectedDevices.delete(socket.id);
    deviceRooms.delete(socket.id);
  });
});

// REST API endpoints
app.get('/api/health', (req, res) => {
  res.json({ 
    status: 'healthy', 
    timestamp: new Date().toISOString(),
    connectedDevices: connectedDevices.size,
    networks: getLocalNetworkInfo()
  });
});

app.get('/api/devices', (req, res) => {
  const devices = Array.from(connectedDevices.values()).map(device => ({
    id: device.id,
    name: device.name,
    platform: device.platform,
    lastSeen: device.lastSeen
  }));
  
  res.json({ devices });
});

// Cleanup inactive devices every 30 seconds
setInterval(() => {
  const now = new Date();
  const timeout = 60000; // 1 minute timeout
  
  for (const [socketId, device] of connectedDevices.entries()) {
    if (now - device.lastSeen > timeout) {
      console.log(`Removing inactive device: ${device.name}`);
      
      const deviceRoom = deviceRooms.get(socketId);
      if (deviceRoom) {
        io.to(deviceRoom).emit('device-left', {
          deviceId: socketId,
          deviceName: device.name
        });
      }
      
      connectedDevices.delete(socketId);
      deviceRooms.delete(socketId);
    }
  }
}, 30000);

server.listen(PORT, () => {
  console.log(`🚀 AirShare server running on port ${PORT}`);
  console.log(`📡 WebSocket server ready for connections`);
  console.log(`🌐 Local networks detected:`);
  getLocalNetworkInfo().forEach(network => {
    console.log(`   - ${network.interface}: ${network.address}/${network.netmask} (subnet: ${network.subnet})`);
  });
});

export default app;