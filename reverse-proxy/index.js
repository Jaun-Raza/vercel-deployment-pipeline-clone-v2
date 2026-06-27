const express = require('express');
const httpProxy = require('http-proxy');
const { SignatureV4 } = require('@aws-sdk/signature-v4');
const { HttpRequest } = require('@aws-sdk/protocol-http');
const { Sha256 } = require('@aws-sdk/crypto-sha256-js');
const { PrismaClient } = require('./generated/prisma/client.js');
const { Pool } = require('pg');
const { PrismaPg } = require('@prisma/adapter-pg');
const { Kafka } = require("kafkajs");
const path = require('node:path');
const fs = require("fs")
const dotenv = require('dotenv');
dotenv.config();

const app = express();
const PORT = 8000;

const BASE_PATH = process.env.B2_REGION;
const BUCKET_NAME = process.env.B2_BUCKET_NAME;
const REGION = "us-east-005";

const proxy = httpProxy.createProxyServer({});

const connectionString = `${process.env.DATABASE_URL}`;
const adapter = new PrismaPg({
    connectionString, ssl: {
        rejectUnauthorized: false
    }
});
const prisma = new PrismaClient({ adapter });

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

const producer = kafka.producer();

async function publishPageVisit(project_id, page) {
    return producer.send({
        topic: `page-visits`,
        messages: [{
            key: 'visit',
            value: JSON.stringify({
                projectId: project_id,
                page
            })
        }
        ]
    })
}

const signer = new SignatureV4({
    credentials: { accessKeyId: process.env.B2_KEY_ID, secretAccessKey: process.env.B2_APP_KEY },
    region: REGION,
    service: 's3',
    sha256: Sha256
});

app.use(async (req, res) => {
    await producer.connect();
    const hostname = req.hostname;
    const subdomain = hostname.split('.')[0];

    const { id } = await prisma.project.findFirst({
        where: {
            subDomain: subdomain
        },
        select: { id: true }
    })

    let clientPath = req.url;

    if (clientPath === '/' || clientPath.endsWith('/')) {
        clientPath += 'index.html';
    }

    if (clientPath.includes(".html")) {
        console.log(`Dynamic page visit counted: ${clientPath}`);
        await publishPageVisit(id, clientPath)
    }


    const reslovesTo = `/${BUCKET_NAME}/_outputs/${id}${clientPath}`;

    const requestToSign = new HttpRequest({
        method: req.method,
        protocol: 'https:',
        hostname: BASE_PATH,
        path: reslovesTo,
        headers: { 'host': BASE_PATH }
    });

    try {
        const signedRequest = await signer.sign(requestToSign);

        req.headers = { ...req.headers, ...signedRequest.headers };
        req.url = reslovesTo;

        proxy.web(req, res, {
            target: `https://${BASE_PATH}`,
            changeOrigin: true,
        }, (err) => {
            console.error('Proxy error:', err);
            if (!res.headersSent) res.status(500).send('Proxy Routing Error.');
        });

    } catch (signError) {
        console.error('Signing failed:', signError);
        res.status(500).send('Authorization signature failed.');
    }
});

app.listen(PORT, () => {
    console.log(`Reverse proxy server is running on port ${PORT}`);
});