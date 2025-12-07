const amqp = require('amqplib');
const { Pool } = require('pg');

const pool = new Pool({
  user: process.env.DB_USER,
  host: process.env.DB_HOST,
  database: process.env.DB_NAME,
  password: process.env.DB_PASSWORD,
  port: process.env.DB_PORT,
});

async function start() {
  try {
    await pool.query(`CREATE TABLE IF NOT EXISTS click_history (id SERIAL PRIMARY KEY, count INT, created_at TIMESTAMP)`);
    console.log("History Table Ready");

    await new Promise(r => setTimeout(r, 10000));
    
    const connection = await amqp.connect(`amqp://${process.env.RABBIT_HOST}`);
    const channel = await connection.createChannel();
    const EXCHANGE_NAME = 'click_events';

    // 1. Assert Exchange
    await channel.assertExchange(EXCHANGE_NAME, 'fanout', { durable: false });

    // 2. Create a temporary queue for this service
    const q = await channel.assertQueue('', { exclusive: true });

    // 3. Bind queue to exchange
    channel.bindQueue(q.queue, EXCHANGE_NAME, '');
    
    console.log("History Service Waiting for messages...");

    channel.consume(q.queue, async (msg) => {
      if (msg !== null) {
        const content = JSON.parse(msg.content.toString());
        // Save to DB
        try {
          await pool.query('INSERT INTO click_history (count, created_at) VALUES ($1, $2)', [content.count, content.timestamp]);
          console.log("Saved to History DB:", content.action);
          channel.ack(msg);
        } catch (err) { console.error("DB Save Error", err); }
      }
    });
  } catch (err) {
    console.error("History Error:", err);
    setTimeout(start, 5000);
  }
}
start();