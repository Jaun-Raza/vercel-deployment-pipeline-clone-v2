import Docker from 'dockerode';
const docker = new Docker();
import dotenv from 'dotenv';
dotenv.config();

export async function runBuildTask(projectId, gitUrl, deploymentId, onLog) {
    try {
        onLog?.(`Starting build for project: ${projectId}`);

        const container = await docker.createContainer({
            Image: 'jaundev/builder-server:latest',
            Env: [
                `GIT_REPOSITORY_URL=${gitUrl}`,
                `PROJECT_ID=${projectId}`,
                `DEPLOYMENT_ID=${deploymentId}`,
                `B2_KEY_ID=${process.env.B2_KEY_ID}`,
                `B2_REGION=${process.env.B2_REGION}`,
                `B2_APP_KEY=${process.env.B2_APP_KEY}`,
                `BUCKET_ID=${process.env.BUCKET_ID}`,
                `B2_BUCKET_NAME=${process.env.B2_BUCKET_NAME}`,
                `KAFKA_USERNAME=${process.env.KAFKA_USERNAME}`,
                `KAFKA_PASSWORD=${process.env.KAFKA_PASSWORD}`,
                `KAFKA_BROKER=${process.env.KAFKA_BROKER}`
            ],
            AttachStdout: true,
            AttachStderr: true,
            HostConfig: {
                Memory: 512 * 1024 * 1024,
            }
        });

        const logStream = await container.attach({
            stream: true,
            stdout: true,
            stderr: true,
            logs: true
        });

        logStream.on('data', (chunk) => {
            const text = chunk.slice(8).toString('utf8').trim();
            if (text) {
                process.stdout.write(text + '\n'); 
                onLog?.(text);                     
            }
        });

        await container.start();
        onLog?.(`--- LOGS START ---`);

        const result = await container.wait();
        onLog?.(`--- LOGS END ---`);
        onLog?.(`Container exited with status: ${result.StatusCode}`);

        await container.remove();
        onLog?.(`Container removed.`);

        return result.StatusCode;

    } catch (error) {
        onLog?.(`Error: ${error.message}`);
        console.error(`Error:`, error);
        throw error;
    }
}