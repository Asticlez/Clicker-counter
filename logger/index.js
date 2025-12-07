const amqp = require('amqplib');
const fs = require('fs');
const path = require('path');

const LOG_FILE = path.join(__dirname, 'logs', 'app.log');

// Ensure log directory exists
if (!fs.existsSync(path.join(__dirname, 'logs'))) {
    fs.mkdirSync(path.join(__dirname, 'logs'));
}

async function start() {
  try {
    console.log("🟧 [P2-MILESTONE] Logger Service Starting...");
    
    // Wait for RabbitMQ to be ready
    await new Promise(r => setTimeout(r, 5000));
    
    const connection = await amqp.connect(`amqp://${process.env.RABBIT_HOST}`);
    const channel = await connection.createChannel();
    const EXCHANGE_NAME = 'click_events';

    await channel.assertExchange(EXCHANGE_NAME, 'fanout', { durable: false });
    const q = await channel.assertQueue('', { exclusive: true });
    channel.bindQueue(q.queue, EXCHANGE_NAME, '');

    console.log("🟧 [P2-MILESTONE] Connected! Waiting for multiples of 10...");

    channel.consume(q.queue, (msg) => {
      if (msg !== null) {
        const content = JSON.parse(msg.content.toString());
        
        // ALGORITHM 2: FILTER LOGIC
        // Only log if the count is a multiple of 10 (10, 20, 30...)
        if (content.count % 10 === 0 && content.count !== 0) {
            const logEntry = `[${content.timestamp}] [MILESTONE] !!! HIT ${content.count} !!!\n`;
            
            fs.appendFile(LOG_FILE, logEntry, (err) => {
              if (err) console.error("Write Error:", err);
              else console.log(`🟧 [P2-MILESTONE] CELEBRATION! User hit count: ${content.count}`);
            });
        } else {
            // Optional: Print to console just to show we ignored it
            // console.log(`[P2] Ignoring count: ${content.count}`);
        }
        
        channel.ack(msg);
      }
    });
  } catch (err) {
    console.error("Logger Error:", err);
    setTimeout(start, 5000);
  }
}
start();