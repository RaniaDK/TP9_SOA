require('dotenv').config();
const express = require('express');
const { Pool } = require('pg');

const app = express();
const PORT = process.env.PORT || 3000;

// PostgreSQL connection pool
const pool = new Pool({
  host: process.env.PG_HOST || 'localhost',
  port: parseInt(process.env.PG_PORT) || 5432,
  user: process.env.PG_USER || 'postgres',
  password: process.env.PG_PASSWORD || 'postgres',
  database: process.env.PG_DATABASE || 'tp9_kafka',
});

// GET /messages - Récupérer tous les messages
app.get('/messages', async (req, res) => {
  try {
    const result = await pool.query(
      'SELECT * FROM kafka_messages ORDER BY created_at DESC'
    );
    res.json({
      count: result.rows.length,
      messages: result.rows,
    });
  } catch (err) {
    console.error('Erreur GET /messages:', err.message);
    res.status(500).json({ error: 'Erreur interne du serveur' });
  }
});

// GET /messages/:id - Récupérer un message par ID
app.get('/messages/:id', async (req, res) => {
  const { id } = req.params;

  try {
    const result = await pool.query(
      'SELECT * FROM kafka_messages WHERE id = $1',
      [id]
    );

    if (result.rows.length === 0) {
      return res.status(404).json({ error: 'Message non trouvé' });
    }

    res.json(result.rows[0]);
  } catch (err) {
    console.error(`Erreur GET /messages/${id}:`, err.message);
    res.status(500).json({ error: 'Erreur interne du serveur' });
  }
});

app.listen(PORT, () => {
  console.log(`API REST démarrée sur http://localhost:${PORT}`);
  console.log(`  GET /messages      - Tous les messages`);
  console.log(`  GET /messages/:id  - Message par ID`);
});
