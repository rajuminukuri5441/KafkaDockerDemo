const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const { Kafka } = require('kafkajs');

const app = express();
const server = http.createServer(app);
const io = new Server(server);

app.use(express.static('public'));

const kafka = new Kafka({
  clientId: 'web-demo-app',
  brokers: ['localhost:9092']
});

const producer = kafka.producer();
const consumer = kafka.consumer({ groupId: 'web-demo-group-v2' });
let isConsumerReady = false;
async function initKafka() {
  const admin = kafka.admin();

  // 1. Ensure topic is created with multiple partitions (e.g., 3 partitions)
  await admin.connect();
  try {
    await admin.createTopics({
      topics: [
        {
          topic: 'user-clicks',
          numPartitions: 3,     // 👈 Multiple partitions configured here
          replicationFactor: 1 
        }
      ],
    });
    console.log('✅ Topic "user-clicks" created with 3 partitions.');
  } catch (e) {
    console.log('ℹ️ Topic likely already exists, skipping creation.');
  }
  await admin.disconnect();

  // 2. Connect Producer and Consumer
  await producer.connect();
  await consumer.connect();

  await consumer.subscribe({ topic: 'user-clicks', fromBeginning: true });
  console.log('✅ Consumer subscribed to topic!');

  // 3. Start Consumer Loop
  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const eventData = JSON.parse(message.value.toString());
      const messageKey = message.key ? message.key.toString() : 'No Key';
      
      // Broadcast partition, offset, and key back to the UI
      io.emit('kafka-event-received', {
        topic,
        partition,
        offset: message.offset,
        key: messageKey,
        payload: eventData
      });
    },
  });
  isConsumerReady = true;
}

// Handle WebSocket requests from frontend
io.on('connection', (socket) => {

    // Existing producer handler...
  socket.on('produce-kafka-event', async (data) => {
    const messageKey = `user-${data.userId}`;
    await producer.send({
      topic: 'user-clicks',
      messages: [{ key: messageKey, value: JSON.stringify(data) }],
    });
  });

  // ⏸️ Pause Consumer logic
  socket.on('pause-consumer', () => {
    if (!isConsumerReady) {
      console.warn('⚠️ Cannot pause: Consumer is still initializing...');
      return;
    }
    console.log('⏸️ Pausing Kafka Consumer...');
    consumer.pause([{ topic: 'user-clicks' }]);
    io.emit('consumer-status', { paused: true });
  });

  // ▶️ Resume Consumer logic
  socket.on('resume-consumer', () => {
    if (!isConsumerReady) {
      console.warn('⚠️ Cannot resume: Consumer is still initializing...');
      return;
    }
    console.log('▶️ Resuming Kafka Consumer...');
    consumer.resume([{ topic: 'user-clicks' }]);
    io.emit('consumer-status', { paused: false });
  });

});

server.listen(3000, () => {
  console.log('🚀 Server running on http://localhost:3000');
  initKafka().catch(console.error);
});