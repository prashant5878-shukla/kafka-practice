const { Kafka } = require("kafkajs");

const kafka = new Kafka({
    clientId: "payment-service",
    brokers: ["localhost:9092"],
});

const consumer = kafka.consumer({ groupId: "payment-group" });
const producer = kafka.producer();

async function run() {
    await consumer.connect();
    await producer.connect();

    await consumer.subscribe({ topic: "order-created", fromBeginning: true });

    await consumer.run({
        eachMessage: async ({ partition, message }) => {
            const order = JSON.parse(message.value.toString());

            console.log(
                `Processing payment for ${order.orderId} from partition ${partition}`
            );

            // Simulate payment success
            await producer.send({
                topic: "payment-completed",
                messages: [
                    {
                        key: order.userId,
                        value: JSON.stringify({
                            orderId: order.orderId,
                            userId: order.userId,
                            status: "PAID",
                        }),
                    },
                ],
            });

            console.log(`Payment completed for ${order.orderId}`);
        },
    });
}

run();
