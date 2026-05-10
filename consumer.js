require('dotenv').config();
const { Kafka } = require('kafkajs');
const { Pool } = require('pg');

// PostgreSQL connection pool
const pool = new Pool({
  host: process.env.PG_HOST || 'localhost',
  port: parseInt(process.env.PG_PORT) || 5432,
  user: process.env.PG_USER || 'postgres',
  password: process.env.PG_PASSWORD || 'postgres',
  database: process.env.PG_DATABASE || 'tp9_kafka',
});

// Kafka setup
const kafka = new Kafka({
  clientId: 'tp9-consumer',
  brokers: [process.env.KAFKA_BROKER || 'localhost:9092'],
});

const consumer = kafka.consumer({ groupId: 'test-group' });
const topic = process.env.KAFKA_TOPIC || 'test-topic';

const run = async () => {
  // Verify database connection
  try {
    await pool.query('SELECT 1');
    console.log('Connecté à PostgreSQL');
  } catch (err) {
    console.error('Erreur de connexion PostgreSQL:', err.message);
    process.exit(1);
  }

  await consumer.connect();
  console.log('Consommateur connecté à Kafka');

  await consumer.subscribe({ topic, fromBeginning: true });

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const key = message.key?.toString();
      const value = message.value?.toString();
      const offset = message.offset;

      console.log('Message reçu:', { topic, partition, offset, key, value });

      // Parse the JSON payload and insert into PostgreSQL
      try {
        const payload = JSON.parse(value);

        await pool.query(
          `INSERT INTO kafka_messages (topic, partition_num, offset_num, key, payload)
           VALUES ($1, $2, $3, $4, $5)`,
          [topic, partition, offset, key, JSON.stringify(payload)]
        );

        console.log('Message enregistré en base de données');
      } catch (err) {
        console.error('Erreur lors de l\'insertion:', err.message);
      }
    },
  });
};

run().catch(console.error);
