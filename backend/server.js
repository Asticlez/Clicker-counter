const express = require('express');
const cors = require('cors');
const { Pool } = require('pg');
const amqp = require('amqplib');

const app = express();
const PORT = process.env.PORT || 8000;

app.use(cors());
app.use(express.json());

// --- DATABASE ---
const pool = new Pool({
  user: process.env.DB_USER,
  host: process.env.DB_HOST,
  database: process.env.DB_NAME,
  password: process.env.DB_PASSWORD,
  port: process.env.DB_PORT,
});

// --- RABBITMQ (EXCHANGE SETUP) ---
let channel = null;
const EXCHANGE_NAME = 'click_events'; // We use an Exchange now!

async function connectRabbit() {
  try {
    await new Promise(r => setTimeout(r, 5000));
    const connection = await amqp.connect(`amqp://${process.env.RABBIT_HOST}`);
    channel = await connection.createChannel();
    // Create a Fanout Exchange (Broadcast)
    await channel.assertExchange(EXCHANGE_NAME, 'fanout', { durable: false });
    console.log("Backend Connected to RabbitMQ Exchange");
  } catch (error) {
    console.log("RabbitMQ Error:", error.message);
    setTimeout(connectRabbit, 5000);
  }
}
connectRabbit();

// --- DB INIT ---
const initDB = async () => {
  try {
    await pool.query('CREATE TABLE IF NOT EXISTS clicks (id SERIAL PRIMARY KEY, count INT)');
    await pool.query('INSERT INTO clicks (id, count) VALUES (1, 0) ON CONFLICT (id) DO NOTHING');
  } catch (err) { console.error(err); }
};
setTimeout(initDB, 5000);

// --- ROUTES ---
// Helper to Update DB and Broadcast to RabbitMQ
async function handleAction(res, query, actionType) {
  try {
    const result = await pool.query(query);
    const newCount = result.rows[0].count;

    // BROADCAST MESSAGE
    if (channel) {
      const msg = JSON.stringify({ 
        count: newCount, 
        timestamp: new Date(),
        action: actionType // e.g., "CLICK", "DECREASE", "RESET"
      });
      // Publish to the Exchange (Empty string '' means send to everyone)
      channel.publish(EXCHANGE_NAME, '', Buffer.from(msg));
      console.log("Broadcasted:", msg);
    }

    res.json({ count: newCount });
  } catch (err) {
    console.error(err);
    res.status(500).json({ error: 'DB Error' });
  }
}

app.get('/api/count', async (req, res) => {
  try {
    const result = await pool.query('SELECT count FROM clicks WHERE id = 1');
    if (result.rows.length > 0) res.json({ count: result.rows[0].count });
    else res.json({ count: 0 });
  } catch (err) { res.status(500).json({ error: 'DB Error' }); }
});

app.get('/api/history', async (req, res) => {
  try {
    const result = await pool.query('SELECT * FROM click_history ORDER BY created_at DESC LIMIT 20');
    res.json(result.rows);
  } catch (err) { res.status(500).json({ error: 'DB Error' }); }
});

app.post('/api/click', async (req, res) => {
  await handleAction(res, 'UPDATE clicks SET count = count + 1 WHERE id = 1 RETURNING count', 'INCREASE');
});

app.post('/api/decrease', async (req, res) => {
  await handleAction(res, 'UPDATE clicks SET count = count - 1 WHERE id = 1 RETURNING count', 'DECREASE');
});

app.post('/api/reset', async (req, res) => {
  await handleAction(res, 'UPDATE clicks SET count = 0 WHERE id = 1 RETURNING count', 'RESET');
});

app.listen(PORT, () => {
    console.log(`Backend running on port ${PORT}`);
});