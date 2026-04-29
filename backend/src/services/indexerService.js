"use strict";

const { server } = require("./stellar");
const pool = require("../db/pool");
const { computeBadges } = require("./store");
const { v4: uuidv4 } = require("uuid");

let wss = null;
let closeStream = null;
let indexerStatus = {
  syncing: false,
  lastProcessedLedger: 0,
  processedCount: 0,
  lastError: null,
};

function setWebSocketServer(socketServer) {
  wss = socketServer;
}

async function startIndexer() {
  if (closeStream) {
    closeStream();
  }
  
  indexerStatus.syncing = true;
  console.log("[Indexer] Starting Horizon SSE stream...");

  try {
    // 1. Get all active project wallet addresses
    const res = await pool.query("SELECT id, wallet_address FROM projects WHERE status = 'active'");
    const projects = res.rows;
    const projectMap = new Map();
    for (const p of projects) {
      projectMap.set(p.wallet_address, p.id);
    }

    // 2. Stream all payments
    closeStream = server.payments()
      .cursor("now")
      .stream({
        onmessage: async (payment) => {
          if (payment.type !== "payment" && payment.type !== "create_account") return;
          
          const destination = payment.to || payment.account || payment.destination;
          const projectId = projectMap.get(destination);
          
          if (!projectId) return; // Not a payment to a known project

          const isNativeXLM = payment.asset_type === "native" || !payment.asset_type || payment.asset_code === "XLM";
          if (!isNativeXLM) return;

          const amount = payment.amount || payment.starting_balance || "0";
          const donorAddress = payment.from || payment.funder || payment.source_account;
          const txHash = payment.transaction_hash;
          const pagingToken = payment.paging_token;

          indexerStatus.lastProcessedLedger = pagingToken;

          try {
            await processDonation(projectId, donorAddress, amount, txHash);
            indexerStatus.processedCount++;
          } catch (err) {
            console.error("[Indexer] Error processing donation:", err);
            indexerStatus.lastError = err.message;
          }
        },
        onerror: (err) => {
          console.error("[Indexer] Horizon stream error:", err);
          indexerStatus.syncing = false;
          indexerStatus.lastError = "Stream error";
        }
      });
  } catch (err) {
    console.error("[Indexer] Failed to start:", err);
    indexerStatus.syncing = false;
    indexerStatus.lastError = err.message;
  }
}

async function processDonation(projectId, donorAddress, amount, txHash) {
  const client = await pool.connect();
  try {
    await client.query("BEGIN");

    // 1. Check if donation already exists
    const checkRes = await client.query("SELECT id FROM donations WHERE transaction_hash = $1", [txHash]);
    if (checkRes.rowCount > 0) {
      // Deduplicate
      await client.query("ROLLBACK");
      return;
    }

    const donationId = uuidv4();
    const amountNum = parseFloat(amount);

    // 2. Insert Donation
    await client.query(
      `INSERT INTO donations (id, project_id, donor_address, amount_xlm, amount, currency, transaction_hash, created_at)
       VALUES ($1, $2, $3, $4, $5, 'XLM', $6, NOW())`,
      [donationId, projectId, donorAddress, amount, amount, txHash]
    );

    // 3. Update Project Totals
    const co2OffsetAdded = Math.floor(amountNum * 13.3); // Simplified equivalent
    const projRes = await client.query(
      `UPDATE projects 
       SET raised_xlm = raised_xlm + $1, 
           donor_count = donor_count + 1,
           co2_offset_kg = co2_offset_kg + $2,
           updated_at = NOW()
       WHERE id = $3
       RETURNING name, raised_xlm, donor_count`,
      [amountNum, co2OffsetAdded, projectId]
    );

    // 4. Update Donor Profile (Badges and Leaderboard)
    // First ensure profile exists
    await client.query(
      `INSERT INTO profiles (public_key, total_donated_xlm, projects_supported) 
       VALUES ($1, 0, 0) ON CONFLICT (public_key) DO NOTHING`,
      [donorAddress]
    );

    // Get current total to compute badges
    const profRes = await client.query(
      `UPDATE profiles
       SET total_donated_xlm = total_donated_xlm + $1,
           projects_supported = projects_supported + 1,
           updated_at = NOW()
       WHERE public_key = $2
       RETURNING total_donated_xlm`,
      [amountNum, donorAddress]
    );
    
    const newTotal = parseFloat(profRes.rows[0].total_donated_xlm);
    const newBadges = computeBadges(newTotal);

    await client.query(
      `UPDATE profiles SET badges = $1::jsonb WHERE public_key = $2`,
      [JSON.stringify(newBadges), donorAddress]
    );

    await client.query("COMMIT");
    console.log(`[Indexer] Recorded donation of ${amount} XLM from ${donorAddress} to project ${projectId}`);

    // 5. Emit WebSocket Event
    if (wss) {
      const eventData = JSON.stringify({
        type: "NEW_DONATION",
        data: {
          projectId,
          projectName: projRes.rows[0].name,
          donorAddress,
          amountXLM: amount,
          transactionHash: txHash
        }
      });
      wss.clients.forEach((clientWs) => {
        if (clientWs.readyState === 1) { // 1 = OPEN
          clientWs.send(eventData);
        }
      });
    }

  } catch (err) {
    await client.query("ROLLBACK");
    throw err;
  } finally {
    client.release();
  }
}

function getIndexerStatus() {
  return indexerStatus;
}

module.exports = {
  startIndexer,
  setWebSocketServer,
  getIndexerStatus,
};
