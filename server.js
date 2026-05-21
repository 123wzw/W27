const express = require('express');
const http = require('http');
const WebSocket = require('ws');
const { Client } = require('ssh2');
const { v4: uuidv4 } = require('uuid');
const path = require('path');

const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

const sessions = new Map();

app.use(express.static(path.join(__dirname, 'public')));
app.use(express.json());

app.get('/share/:sessionId', (req, res) => {
  res.sendFile(path.join(__dirname, 'public', 'viewer.html'));
});

app.post('/api/generate-share', (req, res) => {
  const { sessionId } = req.body;
  if (!sessions.has(sessionId)) {
    return res.status(404).json({ error: 'Session not found' });
  }
  const shareToken = uuidv4();
  const session = sessions.get(sessionId);
  session.shareToken = shareToken;
  session.shareEnabled = true;
  res.json({
    shareUrl: `/share/${shareToken}`,
    shareToken
  });
});

app.get('/api/session/:token', (req, res) => {
  const { token } = req.params;
  for (const [sessionId, session] of sessions.entries()) {
    if (session.shareToken === token && session.shareEnabled) {
      return res.json({
        sessionId,
        exists: true
      });
    }
  }
  res.json({ exists: false });
});

wss.on('connection', (ws, req) => {
  const url = new URL(req.url, 'http://localhost');
  const sessionId = url.searchParams.get('sessionId');
  const role = url.searchParams.get('role');
  const shareToken = url.searchParams.get('shareToken');
  const permission = url.searchParams.get('permission') || 'read';

  if (role === 'viewer') {
    handleViewerConnection(ws, shareToken, permission);
    return;
  }

  handleControllerConnection(ws, sessionId);
});

function handleControllerConnection(ws, sessionId) {
  const actualSessionId = sessionId || uuidv4();
  
  ws.send(JSON.stringify({
    type: 'session-init',
    sessionId: actualSessionId
  }));

  sessions.set(actualSessionId, {
    controller: ws,
    viewers: new Map(),
    shareEnabled: false,
    shareToken: null,
    outputBuffer: [],
    cols: 80,
    rows: 24,
    sshClient: null,
    sshStream: null
  });

  const session = sessions.get(actualSessionId);

  ws.on('message', (message) => {
    let data;
    try {
      data = JSON.parse(message.toString());
    } catch (e) {
      return;
    }

    if (data.type === 'ssh-connect') {
      if (session.sshClient) {
        session.sshClient.end();
      }
      session.sshClient = new Client();
      
      session.sshClient.on('ready', () => {
        ws.send(JSON.stringify({ type: 'ssh-connected' }));
        
        session.cols = data.cols || 80;
        session.rows = data.rows || 24;
        
        session.sshClient.shell({
          term: data.term || 'xterm-256color',
          cols: session.cols,
          rows: session.rows
        }, (err, stream) => {
          if (err) {
            ws.send(JSON.stringify({ type: 'error', message: err.message }));
            return;
          }
          
          session.sshStream = stream;
          
          stream.on('data', (chunk) => {
            const output = chunk.toString('binary');
            session.outputBuffer.push(output);
            if (session.outputBuffer.length > 10000) {
              session.outputBuffer = session.outputBuffer.slice(-5000);
            }
            
            ws.send(JSON.stringify({
              type: 'output',
              data: output
            }));
            
            for (const [viewerWs, viewerInfo] of session.viewers) {
              if (viewerWs.readyState === WebSocket.OPEN) {
                viewerWs.send(JSON.stringify({
                  type: 'output',
                  data: output
                }));
              }
            }
          });
          
          stream.on('close', () => {
            ws.send(JSON.stringify({ type: 'ssh-disconnected' }));
            for (const [viewerWs] of session.viewers) {
              if (viewerWs.readyState === WebSocket.OPEN) {
                viewerWs.send(JSON.stringify({ type: 'ssh-disconnected' }));
              }
            }
          });
          
          stream.stderr.on('data', (chunk) => {
            const output = chunk.toString('binary');
            ws.send(JSON.stringify({
              type: 'output',
              data: output
            }));
            for (const [viewerWs] of session.viewers) {
              if (viewerWs.readyState === WebSocket.OPEN) {
                viewerWs.send(JSON.stringify({
                  type: 'output',
                  data: output
                }));
              }
            }
          });
        });
      });
      
      session.sshClient.on('error', (err) => {
        ws.send(JSON.stringify({ type: 'error', message: err.message }));
      });
      
      session.sshClient.connect({
        host: data.host,
        port: data.port || 22,
        username: data.username,
        password: data.password,
        readyTimeout: 20000
      });
      
    } else if (data.type === 'input' && session.sshStream) {
      session.sshStream.write(data.data);
      
    } else if (data.type === 'resize' && session.sshStream) {
      session.cols = data.cols;
      session.rows = data.rows;
      session.sshStream.setWindow(data.rows, data.cols);
      
      for (const [viewerWs] of session.viewers) {
        if (viewerWs.readyState === WebSocket.OPEN) {
          viewerWs.send(JSON.stringify({
            type: 'resize',
            cols: data.cols,
            rows: data.rows
          }));
        }
      }
      
    } else if (data.type === 'generate-share') {
      const shareToken = uuidv4();
      session.shareToken = shareToken;
      session.shareEnabled = true;
      ws.send(JSON.stringify({
        type: 'share-url',
        shareUrl: `/share/${shareToken}`,
        shareToken
      }));
      
    } else if (data.type === 'disable-share') {
      session.shareEnabled = false;
      for (const [viewerWs] of session.viewers) {
        viewerWs.close();
      }
      session.viewers.clear();
      ws.send(JSON.stringify({ type: 'share-disabled' }));
    }
  });

  ws.on('close', () => {
    if (session.sshClient) {
      session.sshClient.end();
    }
    if (session) {
      for (const [viewerWs] of session.viewers) {
        viewerWs.close();
      }
      sessions.delete(actualSessionId);
    }
  });
}

function handleViewerConnection(ws, shareToken, permission) {
  let targetSessionId = null;
  const canWrite = permission === 'write';
  
  for (const [sessionId, session] of sessions.entries()) {
    if (session.shareToken === shareToken && session.shareEnabled) {
      targetSessionId = sessionId;
      break;
    }
  }
  
  if (!targetSessionId) {
    ws.send(JSON.stringify({ type: 'error', message: 'Invalid or expired share link' }));
    ws.close();
    return;
  }
  
  const session = sessions.get(targetSessionId);
  session.viewers.set(ws, { permission: canWrite ? 'write' : 'read' });
  
  ws.send(JSON.stringify({
    type: 'viewer-init',
    sessionId: targetSessionId,
    cols: session.cols,
    rows: session.rows,
    permission: canWrite ? 'write' : 'read'
  }));
  
  ws.send(JSON.stringify({
    type: 'resize',
    cols: session.cols,
    rows: session.rows
  }));
  
  const bufferedOutput = session.outputBuffer.join('');
  if (bufferedOutput) {
    ws.send(JSON.stringify({
      type: 'output',
      data: bufferedOutput
    }));
  }
  
  ws.on('message', (message) => {
    if (!canWrite) return;
    
    let data;
    try {
      data = JSON.parse(message.toString());
    } catch (e) {
      return;
    }
    
    if (data.type === 'input' && session.sshStream) {
      session.sshStream.write(data.data);
    }
  });
  
  ws.on('close', () => {
    if (targetSessionId && sessions.has(targetSessionId)) {
      sessions.get(targetSessionId).viewers.delete(ws);
    }
  });
}

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`Server running on http://localhost:${PORT}`);
});
