const { Kafka } = require("kafkajs");

const kafka = new Kafka({
    clientId: "order-service",
    brokers: ["localhost:9092"],
});

const producer = kafka.producer();

async function sendOrders() {
    await producer.connect();

    for (let i = 1; i <= 10; i++) {
        const userId = `user${i % 3}`; // 3 users

        await producer.send({
            topic: "order-created",
            messages: [
                {
                    key: userId,
                    value: JSON.stringify({
                        orderId: `order-${i}`,
                        userId,
                    }),
                },
            ],
        });

        console.log(`Sent order-${i} for ${userId}`);
    }

    await producer.disconnect();
}

sendOrders();
