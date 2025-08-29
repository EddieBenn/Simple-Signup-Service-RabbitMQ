const amqp = require("amqplib");
const dotenv = require("dotenv");

dotenv.config();

const RABBITMQ_URL = process.env.RABBITMQ_URL;
const QUEUE_NAME = process.env.QUEUE_NAME;
const MAX_RETRY_ATTEMPTS = 3;

// A mock function to simulate sending an email
async function sendWelcomeEmail(email, name) {
  console.log(`--> Sending welcome email to ${name} at ${email}...`);
  // Simulate a 2-second delay for sending the email
  return new Promise((resolve, reject) =>
    setTimeout(() => {
      // Simulate occasional failures for demonstration
      if (Math.random() < 0.3) {
        console.log(`--> ❌ Failed to send email to ${email}`);
        reject(new Error("Email service temporarily unavailable"));
      } else {
        console.log(`--> ✅ Email sent successfully to ${name} via ${email}.`);
        resolve();
      }
    }, 2000)
  );
}

// The main function that starts the worker
async function startWorker() {
  try {
    const connection = await amqp.connect(RABBITMQ_URL);
    const channel = await connection.createChannel();

    await channel.assertQueue(QUEUE_NAME, { durable: true });

    // This tells RabbitMQ not to give more than one message to this worker at a time.
    // It will wait for the current message to be acknowledged before sending the next one.
    channel.prefetch(1);

    console.log(
      `[*] Waiting for messages in queue: ${QUEUE_NAME}. To exit press CTRL+C`
    );

    // This is the core of the worker. It starts consuming messages from the queue.
    channel.consume(
      QUEUE_NAME,
      async (msg) => {
        if (msg !== null) {
          const task = JSON.parse(msg.content.toString());
          console.log(`[x] Received job for email: ${task.email}`);

          // Get retry count from message headers (defaults to 0)
          const retryCount = msg.properties.headers?.retryCount || 0;
          console.log(
            `[i] Retry attempt: ${retryCount + 1}/${MAX_RETRY_ATTEMPTS}`
          );

          try {
            // Perform the actual work
            await sendWelcomeEmail(task.email, task.name);

            // Acknowledge the message, telling RabbitMQ it's been successfully processed.
            // RabbitMQ can now safely delete it from the queue.
            channel.ack(msg);
            console.log(`[✓] Message acknowledged for ${task.email}`);
          } catch (error) {
            console.error(
              `[!] Error processing message for ${task.email}:`,
              error.message
            );

            if (retryCount < MAX_RETRY_ATTEMPTS - 1) {
              // Requeue the message with incremented retry count
              console.log(
                `[↻] Requeuing message for ${task.email} (attempt ${
                  retryCount + 2
                }/${MAX_RETRY_ATTEMPTS})`
              );

              // Reject and requeue the message
              channel.nack(msg, false, true);

              // Alternative approach: Publish a new message with retry count
              // const newTask = { ...task, retryCount: retryCount + 1 };
              // await channel.sendToQueue(QUEUE_NAME, Buffer.from(JSON.stringify(newTask)), {
              //     persistent: true,
              //     headers: { retryCount: retryCount + 1 }
              // });
              // channel.ack(msg);
            } else {
              console.log(
                `[✗] Max retry attempts reached for ${task.email}. Discarding message.`
              );
              channel.nack(msg, false, false);
            }
          }
        }
      },
      {
        // Manual acknowledgment mode. We will manually call channel.ack().
        noAck: false,
      }
    );
  } catch (error) {
    console.error("Error starting the worker:", error);
  }
}

// Start the worker process
startWorker();
