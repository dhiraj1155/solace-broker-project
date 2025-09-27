require('dotenv').config(); // This must be the very first line
const express = require('express');
const cors = require('cors');
const rhea = require('rhea');
const { PrismaClient } = require('@prisma/client');

// --- INITIALIZATION ---
const app = express();
const prisma = new PrismaClient();
const port = process.env.PORT || 3000;

app.use(cors());
app.use(express.json());

// --- STATE MANAGEMENT ---
let solace = {
    container: null,
    connection: null,
    isConnected: false,
};

// --- SOLACE SUBSCRIBER LOGIC ---
function connectToSolace(details) {
    return new Promise((resolve, reject) => {
        if (solace.isConnected) {
            console.log("Already connected to Solace.");
            return resolve();
        }

        console.log("Attempting to connect to Solace with provided details...");
        solace.container = rhea.create_container();

        // --- Event Handlers ---
        solace.container.on('connection_open', (context) => {
            console.log('Successfully connected to Solace broker.');
            solace.connection = context.connection;
            solace.isConnected = true;
            context.connection.open_receiver(details.queueName);
            resolve();
        });

        solace.container.on('receiver_open', (context) => {
            console.log(`Subscribed to queue: ${details.queueName}. Waiting for messages...`);
        });

        solace.container.on('connection_error', (context) => {
            console.error("Connection Error:", context.error);
            solace.isConnected = false;
            if (context.error) {
                reject(new Error(context.error.description || 'Failed to connect to broker.'));
            }
        });
        
        solace.container.on('disconnected', (context) => {
             console.log("Disconnected from Solace.");
             solace.isConnected = false;
        });

        solace.container.on('message', async (context) => {
            const message = context.message;
            if (message && message.body) {
                // --- THIS IS THE FIX ---
                // Intelligently decode the message body to get the textual content.
                let messageContent;
                const body = message.body;

                if (Buffer.isBuffer(body)) {
                    // Case 1: The body is a raw buffer. Convert it to a string.
                    messageContent = body.toString();
                } else if (typeof body === 'string') {
                    // Case 2: The body is already a string.
                    messageContent = body;
                } else if (typeof body === 'object' && body !== null) {
                    // Case 3: The body is an object, which might contain a buffer.
                    if (body.content && Buffer.isBuffer(body.content)) {
                        // This handles the specific format you were seeing.
                        messageContent = body.content.toString();
                    } else {
                        // If it's another kind of object, format it as a readable JSON string.
                        try {
                            messageContent = JSON.stringify(body, null, 2); // Pretty-prints JSON
                        } catch (e) {
                            messageContent = '[Unstringifiable Object]';
                        }
                    }
                } else {
                    // Fallback for other data types like numbers.
                    messageContent = String(body);
                }
                
                console.log(`Message received: "${messageContent}"`);
                try {
                    await prisma.message.create({ data: { content: messageContent } });
                    console.log('Message saved to MongoDB.');
                } catch (dbError) {
                    console.error('Failed to save message to database:', dbError);
                }
            }
        });
        
        solace.container.connect({
            host: details.host,
            port: details.port,
            username: details.username,
            password: details.password,
            reconnect: true,
            transport: 'tls'
        });
    });
}

// --- API ENDPOINTS ---
app.post('/connect', async (req, res) => {
    const connectionDetails = req.body;
    try {
        await connectToSolace(connectionDetails);
        res.status(200).json({ message: 'Successfully connected and subscribed to queue.' });
    } catch (error) {
        console.error("API Connect Error:", error.message);
        res.status(500).json({ message: error.message || "An unknown error occurred." });
    }
});

app.post('/disconnect', (req, res) => {
    if (solace.connection) {
        console.log("Closing connection to Solace...");
        solace.connection.close();
        solace.isConnected = false;
        res.status(200).json({ message: 'Disconnected successfully.' });
    } else {
        res.status(400).json({ message: 'Not currently connected.' });
    }
});

app.get('/status', (req, res) => {
    res.status(200).json({ isConnected: solace.isConnected });
});

app.get('/messages', async (req, res) => {
    try {
        const messages = await prisma.message.findMany({ orderBy: { receivedAt: 'desc' } });
        res.json(messages);
    } catch (error) {
        console.error('Failed to fetch messages:', error);
        res.status(500).json({ error: 'Could not retrieve messages.' });
    }
});

// --- START THE SERVER ---
app.listen(port, () => {
    console.log(`Backend server is running on http://localhost:${port}`);
});

