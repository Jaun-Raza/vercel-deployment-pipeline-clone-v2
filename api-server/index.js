const express = require('express');
const { generateSlug } = require('random-word-slugs');
const { runBuildTask } = require("./run-docker-image.js");
const { z } = require('zod');
const { PrismaClient } = require('./generated/prisma/client.js');
const { createClient } = require("@clickhouse/client");
const { Kafka } = require("kafkajs")
const { v4: uuidv4 } = require("uuid");
const cors = require('cors');
const dotenv = require('dotenv');
const path = require('node:path');
const { Pool } = require('pg');
const fs = require('fs')
const { PrismaPg } = require('@prisma/adapter-pg')
dotenv.config();

const app = express();
const PORT = 3000;

app.use(express.json());
app.use(cors());

const connectionString = `${process.env.DATABASE_URL}`;
const adapter = new PrismaPg({
    connectionString, ssl: {
        rejectUnauthorized: false
    }
});
const prisma = new PrismaClient({ adapter });

const client = createClient({
    url: process.env.CLICKHOUSE_URL,
    username: process.env.CLICKHOUSE_USER,
    password: process.env.CLICKHOUSE_PASS
});

const kafka = new Kafka({
    clientId: `api-server`,
    brokers: [process.env.KAFKA_BROKER],
    ssl: {
        ca: [fs.readFileSync(path.join(__dirname, "kafka.pem"), "utf-8")]
    },
    sasl: {
        mechanism: 'plain',
        username: process.env.KAFKA_USERNAME,
        password: process.env.KAFKA_PASSWORD
    }
});

const consumer = kafka.consumer({
    groupId: "api-server-logs-consumer"
});

app.post('/project', async (req, res) => {
    const schema = z.object({
        name: z.string(),
        gitUrl: z.string()
    })

    const safeParseResult = schema.safeParse(req.body);
    if (!safeParseResult.success) {
        return res.status(400).json({ error: safeParseResult.error.errors });
    }

    const { gitUrl, name } = safeParseResult.data;

    const project = await prisma.project.create({
        data: {
            name,
            gitUrl,
            subDomain: generateSlug()
        }
    })

    return res.json({ status: 'success', project });
})

app.post('/deploy', async (req, res) => {
    const schema = z.object({
        projectId: z.uuid(),
    })

    const safeParseResult = schema.safeParse(req.body);
    if (!safeParseResult.success) {
        return res.status(400).json({ error: safeParseResult.error.errors });
    }

    const { projectId } = safeParseResult.data;

    const project = await prisma.project.findUnique({ where: { id: projectId } });
    if (!project) {
        return res.status(404).json({ error: 'Project not found' });
    }

    const isThereAnyDeploymentRunning = await prisma.deployment.findFirst({
        where: {
            projectId,
            status: {
                in: ['QUEUED', 'IN_PROGRESS'],
            },
        }
    });

    if (isThereAnyDeploymentRunning) {
        return res.status(400).json({ error: 'There is already a deployment in progress for this project' });
    }

    res.setHeader('Content-Type', 'text/event-stream');
    res.setHeader('Cache-Control', 'no-cache');
    res.setHeader('Connection', 'keep-alive');
    res.flushHeaders();

    const sendLog = (message) => {
        res.write(`data: ${JSON.stringify(message)}\n\n`);
    };

    try {
        const deployment = await prisma.deployment.create({
            data: {
                project: { connect: { id: projectId } },
                status: 'QUEUED'
            }
        });

        await runBuildTask(project.id, project.gitUrl, deployment.id, sendLog);
        sendLog(`deploymentId: ${deployment.id}`)
    } catch (error) {
        res.write(`data: ${JSON.stringify(`Build failed: ${error.message}`)}\n\n`);
    } finally {
        res.end();
    }

})

app.get('/logs/:id', async (req, res) => {
    const id = req.params.id;
    const logs = await client.query({
        query: `SELECT event_id, deployment_id, log, timestamp from log_events where deployment_id = {deployment_id:String}`,
        query_params: {
            deployment_id: id
        },
        format: 'JSONEachRow'
    });
    console.log(id)
    console.log(logs)
    const rawLogs = await logs.json();
    return res.json({ rawLogs })
})

async function initKafkaConsumer() {
    await consumer.connect();
    await consumer.subscribe({ topics: ["container-logs", "page-visits"], fromBeginning: true });

    await consumer.run({
        autoCommit: false,
        eachBatch: async function ({ batch, heartbeat, commitOffsetsIfNecessary, resolveOffset }) {
            const messages = batch.messages;
            const currentTopic = batch.topic;

            console.log(`Received ${messages.length} messages from topic: ${currentTopic}`);

            for (const message of messages) {
                const stringMessages = message.value.toString();
                const payload = JSON.parse(stringMessages)

                if (currentTopic === "container-logs") {
                    const { projectId, deploymentId, log } = payload;
                    const { query_id } = await client.insert({
                        table: 'log_events',
                        values: [{ event_id: uuidv4(), deployment_id: deploymentId, log }],
                        format: 'JSONEachRow'
                    });
                    console.log("log_events: " + query_id);
                } else if (currentTopic === "page-visits") {
                    const { projectId, page } = payload;
                    const { query_id } = await client.insert({
                        table: "page_visits",
                        values: [{ event_id: uuidv4(), project_id: projectId, page }],
                        format: 'JSONEachRow'
                    });
                    console.log('visits: ' + query_id);
                }
                resolveOffset(message.offset);
                await commitOffsetsIfNecessary(message.offset);
                await heartbeat();
            }
        }
    })
}

initKafkaConsumer();

app.listen(PORT, () => {
    console.log(`API Server is running on port ${PORT}`);
});