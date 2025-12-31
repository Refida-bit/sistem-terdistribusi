import { Kafka } from 'kafkajs';
import readline from 'readline';

const kafka = new Kafka({
    clientId: 'my-producer',
    brokers: ['localhost:9092']
});

const producer = kafka.producer();

const rl = readline.createInterface({
    input: process.stdin,
    output: process.stdout
});

const promptInput = () => {
    rl.question('Ketik pesan (atau "quit" untuk keluar): ', async (input) => {
        if (input.toLowerCase() === 'quit') {
            console.log('Producer dihentikan.');
            await producer.disconnect();
            rl.close();
            return;
        }

        try {
            await producer.send({
                topic: 'quickstart-events',
                messages: [{ value: input }]
            });
            console.log('Pesan dikirim:', input);
        } catch (error) {
            console.error('Gagal mengirim pesan:', error);
        }

        promptInput();
    });
};
const run = async () => {
    await producer.connect();
    console.log('Producer terhubung ke Kafka');
    promptInput();
};
run().catch(console.error);