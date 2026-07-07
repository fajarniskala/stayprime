const { Kafka, Partitioners } = require('kafkajs');

// Inisialisasi client Kafka Khusus Frontend (Pengirim Pesan)
const kafka = new Kafka({
    clientId: 'stayprime-frontend-client', // Namanya dibedain dari backend
    brokers: ['kafka-1:9092', 'kafka-2:9093', 'kafka-3:9094'], 
    logLevel: 1
});

const producer = kafka.producer({
    createPartitioner: Partitioners.LegacyPartitioner
});

let isProducerConnected = false;

async function initKafka() {
    try {
        await producer.connect();
        isProducerConnected = true;
        console.log('✅ [Kafka Frontend] Producer siap ngirim pesan dari UI.');

        producer.on(producer.events.DISCONNECT, async () => {
            console.warn('⚠️ [Kafka Frontend] Producer terputus! Mencoba reconnect...');
            isProducerConnected = false;
        });
    } catch (error) {
        console.error('❌ [Kafka Frontend Error] Gagal connect:', error.message);
    }
}

async function sendMessage(topic, messageObj) {
    try {
        if (!isProducerConnected) {
            await producer.connect();
            isProducerConnected = true;
        }

        await producer.send({
            topic: topic,
            messages: [{ value: JSON.stringify(messageObj) }],
        });
        console.log(`📨 [Kafka Frontend] Berhasil ngirim data pesanan ke topik '${topic}'`);
    } catch (error) {
        console.error(`❌ [Kafka Frontend] Gagal kirim ke ${topic}:`, error.message);
    }
}

module.exports = { initKafka, sendMessage };