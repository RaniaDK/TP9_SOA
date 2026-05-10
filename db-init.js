require('dotenv').config();
const { Pool } = require('pg');

const pool = new Pool({
  host: process.env.PG_HOST || 'localhost',
  port: parseInt(process.env.PG_PORT) || 5432,
  user: process.env.PG_USER || 'postgres',
  password: process.env.PG_PASSWORD || 'postgres',
  database: process.env.PG_DATABASE || 'tp9_kafka',
});

const createTable = async () => {
  const query = `
    CREATE TABLE IF NOT EXISTS kafka_messages (
      id SERIAL PRIMARY KEY,
      topic VARCHAR(255) NOT NULL,
      partition_num INTEGER NOT NULL,
      offset_num BIGINT NOT NULL,
      key VARCHAR(255),
      payload JSONB NOT NULL,
      created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
  `;

  try {
    await pool.query(query);
    console.log('Table kafka_messages créée avec succès (ou existe déjà).');
  } catch (err) {
    console.error('Erreur lors de la création de la table:', err.message);
  } finally {
    await pool.end();
  }
};

createTable();
