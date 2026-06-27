const { exec } = require("child_process");
const path = require("path");
const { S3Client, PutObjectCommand } = require("@aws-sdk/client-s3");
const mime = require('mime-types');
const B2 = require("backblaze-b2");
const fs = require("fs");
const { Kafka } = require("kafkajs")
const dotenv = require("dotenv");
dotenv.config();

const s3Client = new S3Client({
    endpoint: process.env.B2_REGION,
    region: "us-east-005",
    forcePathStyle: true, 
    credentials: {
        accessKeyId: process.env.B2_KEY_ID,
        secretAccessKey: process.env.B2_APP_KEY,
    },
});

const PROJECT_ID = process.env.PROJECT_ID;
const DEPLOYMENT_ID = process.env.DEPLOYMENT_ID;

const kafka = new Kafka({
    clientId: `docker-build-server-${DEPLOYMENT_ID}`,
    brokers: [process.env.KAFKA_BROKER],
    ssl: {
        ca: [fs.readFileSync(path.join(__dirname, "kafka.pem"), "utf-8")]
    },
    sasl: {
        mechanism: 'plain',
        username: process.env.KAFKA_USERNAME,
        password: process.env.KAFKA_PASSWORD
    }
})

const producer = kafka.producer();

async function publishLog(log) {
    return producer.send({
        topic: `container-logs`,
        messages: [{ key: 'log', value: JSON.stringify({ projectId: PROJECT_ID, deploymentId: DEPLOYMENT_ID, log }) }]
    })
}

async function init() {
    await producer.connect();

    console.log("Executing script.js");
    await publishLog("Build Started...");
    const outDirPath = path.join(__dirname, "output");

    const p = exec(`cd ${outDirPath} && npm install && npm run build`);

    p.stdout.on("data", async (data) => {
        console.log(data.toString());
        await publishLog(data.toString());
    });
    p.stdout.on("error", async (data) => {
        console.log("Error: " + data.toString());
        await publishLog("Error: " + data.toString());
    });

    p.on("close", async () => {
        console.log("Build Completed");
        await publishLog("Build Completed");
        const distFolderPath = path.join(__dirname, "output", "dist");
        const isDistFolderPathExists = fs.existsSync(distFolderPath);
        const distFolderContent = fs.readdirSync(isDistFolderPathExists ? distFolderPath : path.join(__dirname, "output"), { recursive: true });

        console.log("Start to upload");
        await publishLog("Start to upload");

        for (const file of distFolderContent) {
            const filePath = path.join(isDistFolderPathExists ? distFolderPath : path.join(__dirname, "output"), file);
            if (fs.lstatSync(filePath).isDirectory()) continue;

            console.log("Uploading", file);
            await publishLog("Uploading " + file);
            const relativePath = path.relative(distFolderPath, filePath);

            const command = new PutObjectCommand({
                Bucket: process.env.B2_BUCKET_NAME,
                Key: `_outputs/${PROJECT_ID }/${isDistFolderPathExists ? relativePath : file}`,
                Body: fs.createReadStream(filePath),
                ContentType: mime.lookup(filePath)
            })

            await s3Client.send(command);
        }

        console.log("Done....");
        await publishLog("Done....");
        await producer.disconnect();
        process.exit(0);
    })
}

init()