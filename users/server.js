const express = require("express");
const amqp = require("amqplib");
const dotenv = require("dotenv");

dotenv.config();

const app = express();
app.use(express.json());

const RABBITMQ_URL = process.env.RABBITMQ_URL;
const QUEUE_NAME = process.env.QUEUE_NAME;

let channel, connection;

// Connect to RabbitMQ on server startup
async function connectToRabbitMQ() {
  try {
    connection = await amqp.connect(RABBITMQ_URL);

    connection.on("error", (err) => {
      console.error("RabbitMQ connection error:", err.message);
    });

    connection.on("close", () => {
      console.error("RabbitMQ connection closed. Reconnecting...");
      setTimeout(connectToRabbitMQ, 5000); // retry after 5s
    });

    channel = await connection.createChannel();
    // Assert queue makes sure the queue exists, or creates it if it doesn't.
    await channel.assertQueue(QUEUE_NAME, { durable: true });

    console.log("✅ Connected to RabbitMQ and queue is ready.");
  } catch (error) {
    console.error("❌ Failed to connect to RabbitMQ:", error.message);
    setTimeout(connectToRabbitMQ, 5000); // retry after 5s
  }
}

// The signup endpoint
app.post("/signup", async (req, res) => {
  const { email, name } = req.body;

  if (!email || !name) {
    return res.status(400).json({ message: "Email and name are required." });
  }

  // This is the message (task) we will send to our worker
  const message = {
    email,
    name,
    timestamp: new Date(),
  };

  try {
    if (!channel) {
      return res
        .status(503)
        .json({ message: "Service unavailable. Try again later." });
    }

    // Send the message to the queue
    channel.sendToQueue(QUEUE_NAME, Buffer.from(JSON.stringify(message)), {
      persistent: true, // This makes the message durable
    });

    console.log(`[x] Sent signup email task for ${email} to the queue.`);

    // Respond to the client immediately
    // The 202 Accepted status code is perfect for this "work has been accepted" scenario
    return res.status(202).json({
      message: "Signup request received! A welcome email will be sent shortly.",
    });
  } catch (error) {
    console.error("Error publishing message to RabbitMQ:", error);
    return res.status(500).json({ message: "Internal server error." });
  }
});

const PORT = 3000;
app.listen(PORT, () => {
  console.log(`User Service listening on port ${PORT}`);
  connectToRabbitMQ();
});
