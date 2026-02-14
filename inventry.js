const { Kafka } = require("kafkajs");

const kafka = new Kafka({
    clientId: "inventory-service",
    brokers: ["localhost:9092"],
});

const consumer = kafka.consumer({ groupId: "inventory-group" });

async function run() {
    await consumer.connect();
    await consumer.subscribe({ topic: "payment-completed", fromBeginning: true });

    await consumer.run({
        eachMessage: async ({ partition, message }) => {
            const payment = JSON.parse(message.value.toString());

            console.log(
                `Updating inventory for ${payment.orderId} from partition ${partition}`
            );
        },
    });
}

run();
