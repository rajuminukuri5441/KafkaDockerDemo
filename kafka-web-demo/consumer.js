// consumer.js
const { Kafka } = require('kafkajs');

// Grab consumer instance name from command line arguments (e.g. node consumer.js Worker-1)
const consumerName = process.argv[2] || `Worker-${Math.floor(Math.random() * 1000)}`;

const kafka = new Kafka({
  clientId: consumerName,
  brokers: ['localhost:9092']
});

// IMPORTANT: Shared groupId ensures workers join the exact same Consumer Group
const consumer = kafka.consumer({ groupId: 'web-demo-group-v2' });

async function run() {
  await consumer.connect();
  console.log(`🚀 [${consumerName}] Connected to Kafka.`);

  await consumer.subscribe({ topic: 'user-clicks', fromBeginning: true });

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const data = JSON.parse(message.value.toString());
      console.log(
        `📦 [${consumerName}] Processed event on [Partition ${partition}] | Offset: ${message.offset} | Key: ${message.key}`
      );
    },
  });
}

run().catch(console.error);