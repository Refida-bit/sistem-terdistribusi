import { Kafka } from 'kafkajs';

const kafka = new Kafka({
    clientId: 'my-consumer',
    brokers: ['localhost:9092']
});

const consumer = kafka.consumer({ groupId: 'test-group2' });

const run = async () => {
    await consumer.connect();
    console.log('Consumer connected');

    await consumer.subscribe({ topic: 'quickstart-events', fromBeginning: true });

    await consumer.run({
        eachMessage: async ({ topic, partition, message }) => {
            console.log(`Pesan diterima: ${message.value.toString()}`);
        },
    });
};
run().catch(console.error);