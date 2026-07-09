"use strict";
var __awaiter = (this && this.__awaiter) || function (thisArg, _arguments, P, generator) {
    function adopt(value) { return value instanceof P ? value : new P(function (resolve) { resolve(value); }); }
    return new (P || (P = Promise))(function (resolve, reject) {
        function fulfilled(value) { try { step(generator.next(value)); } catch (e) { reject(e); } }
        function rejected(value) { try { step(generator["throw"](value)); } catch (e) { reject(e); } }
        function step(result) { result.done ? resolve(result.value) : adopt(result.value).then(fulfilled, rejected); }
        step((generator = generator.apply(thisArg, _arguments || [])).next());
    });
};
var __importDefault = (this && this.__importDefault) || function (mod) {
    return (mod && mod.__esModule) ? mod : { "default": mod };
};
Object.defineProperty(exports, "__esModule", { value: true });
const express_1 = __importDefault(require("express"));
const socket_io_1 = require("socket.io");
const node_http_1 = require("node:http");
const redis_1 = require("redis");
const dotenv_1 = __importDefault(require("dotenv"));
const prisma_1 = require("./lib/prisma");
dotenv_1.default.config();
const app = (0, express_1.default)();
const server = (0, node_http_1.createServer)(app);
const io = new socket_io_1.Server(server, {
    cors: {
        origin: `${process.env.NEXT_URL}`,
        credentials: true,
        methods: ['GET', 'POST', 'PUT']
    }
});
// ─── Redis client for lPush / regular commands ────────────────────────────
const client = (0, redis_1.createClient)({
    url: process.env.REDIS_URL,
    socket: {
        reconnectStrategy: retries => {
            if (retries > 5)
                return new Error('Too many retries');
            return Math.min(retries * 50, 500);
        }
    }
});
// ─── Separate Redis client for SUBSCRIBE (pub/sub clients are read-only) ─
const subscriber = (0, redis_1.createClient)({
    url: process.env.REDIS_URL,
    socket: {
        reconnectStrategy: retries => {
            if (retries > 5)
                return new Error('Too many retries (subscriber)');
            return Math.min(retries * 50, 500);
        }
    }
});
app.get('/', (req, res) => {
    res.send("Hello there");
});
app.get('/health', (req, res) => {
    res.send("Healthy");
});
client.on('error', (err) => { console.error('Redis Client Error:', err); });
subscriber.on('error', (err) => { console.error('Redis Subscriber Error:', err); });
// ─── Handle a completed job result from the worker ───────────────────────
function handleWorkerResult(obj, prisma) {
    return __awaiter(this, void 0, void 0, function* () {
        console.log(`[SocketServer] Worker result received — socketId: ${obj.socketId}, status: ${obj.status}`);
        // If this was a submit, write to DB first
        if (obj.runnerType === 'submit') {
            const submitStatus = obj.status.includes('Accepted') ? 'Accepted'
                : obj.status.includes('Wrong Answer') ? 'Wrong Answer'
                    : obj.status.includes('Compilation Error') ? 'Compilation Error'
                        : obj.status.includes('Runtime Error') ? 'Runtime Error'
                            : obj.status.includes('TLE') ? 'Time Limit Reached'
                                : 'Unknown';
            let submissionDate = new Date(obj.submissionTime);
            let today = new Date(Date.UTC(submissionDate.getUTCFullYear(), submissionDate.getUTCMonth(), submissionDate.getUTCDate()));
            let firstDayOfMonth = new Date(Date.UTC(submissionDate.getUTCFullYear(), submissionDate.getUTCMonth(), 1));
            try {
                yield prisma.monthlyActivity.upsert({
                    where: { userId_date: { userId: obj.userId, date: firstDayOfMonth } },
                    update: {},
                    create: { userId: obj.userId, date: firstDayOfMonth }
                });
                const userDailyActivity = yield prisma.dailyActivity.findUnique({
                    where: { userId_date: { userId: obj.userId, date: today } },
                    select: { acceptedSubmissions: true }
                });
                const increaseStreak = ((!userDailyActivity && submitStatus === 'Accepted') || (userDailyActivity && userDailyActivity.acceptedSubmissions === 0)) ? true : false;
                if (increaseStreak) {
                    yield prisma.notification.create({
                        data: { userId: obj.userId, message: 'Successfully Completed Daily Challenge' }
                    });
                }
                yield prisma.dailyActivity.upsert({
                    where: { userId_date: { userId: obj.userId, date: today } },
                    update: submitStatus === 'Accepted'
                        ? { totalSubmissions: { increment: 1 }, acceptedSubmissions: { increment: 1 } }
                        : { totalSubmissions: { increment: 1 } },
                    create: {
                        userId: obj.userId, date: today, totalSubmissions: 1,
                        acceptedSubmissions: submitStatus === 'Accepted' ? 1 : 0, month: firstDayOfMonth
                    }
                });
                yield prisma.submission.create({
                    data: {
                        userId: obj.userId, problemURL: obj.problemURL, code: obj.code,
                        language: obj.language, status: submitStatus,
                        submittedAt: obj.submissionTime, today: today
                    }
                });
                const res = yield prisma.user.findUnique({
                    where: { id: obj.userId },
                    select: { solvedProblems: true, skills: true }
                });
                let alreadySolved = false;
                if (res && res.solvedProblems) {
                    for (const p of res.solvedProblems) {
                        if (p === obj.problemURL) {
                            alreadySolved = true;
                            break;
                        }
                    }
                }
                let pendingSkills = [...new Set([...((res === null || res === void 0 ? void 0 : res.skills) || []), ...((obj === null || obj === void 0 ? void 0 : obj.topics) || [])])];
                if (submitStatus === 'Accepted') {
                    if (alreadySolved) {
                        const diffMap = {
                            Easy: { duplicateTotalSubmissions: { increment: 1 }, duplicateAcceptedSubmissions: { increment: 1 }, duplicateAcceptedEasy: { increment: 1 }, duplicateTotalEasy: { increment: 1 }, skills: pendingSkills, activeDays: { increment: increaseStreak ? 1 : 0 }, currentStreak: { increment: increaseStreak ? 1 : 0 } },
                            Medium: { duplicateTotalSubmissions: { increment: 1 }, duplicateAcceptedSubmissions: { increment: 1 }, duplicateAcceptedMedium: { increment: 1 }, duplicateTotalMedium: { increment: 1 }, skills: pendingSkills, activeDays: { increment: increaseStreak ? 1 : 0 }, currentStreak: { increment: increaseStreak ? 1 : 0 } },
                            Hard: { duplicateTotalSubmissions: { increment: 1 }, duplicateAcceptedSubmissions: { increment: 1 }, duplicateAcceptedHard: { increment: 1 }, duplicateTotalHard: { increment: 1 }, skills: pendingSkills, activeDays: { increment: increaseStreak ? 1 : 0 }, currentStreak: { increment: increaseStreak ? 1 : 0 } },
                        };
                        if (diffMap[obj.difficulty])
                            yield prisma.user.update({ where: { id: obj.userId }, data: diffMap[obj.difficulty] });
                    }
                    else {
                        const diffMap = {
                            Easy: { solvedProblems: { push: obj.problemURL }, totalSubmissions: { increment: 1 }, acceptedSubmissions: { increment: 1 }, acceptedEasy: { increment: 1 }, totalEasy: { increment: 1 }, activeDays: { increment: increaseStreak ? 1 : 0 }, currentStreak: { increment: increaseStreak ? 1 : 0 } },
                            Medium: { solvedProblems: { push: obj.problemURL }, totalSubmissions: { increment: 1 }, acceptedSubmissions: { increment: 1 }, acceptedMedium: { increment: 1 }, totalMedium: { increment: 1 }, activeDays: { increment: increaseStreak ? 1 : 0 }, currentStreak: { increment: increaseStreak ? 1 : 0 } },
                            Hard: { solvedProblems: { push: obj.problemURL }, totalSubmissions: { increment: 1 }, acceptedSubmissions: { increment: 1 }, acceptedHard: { increment: 1 }, totalHard: { increment: 1 }, activeDays: { increment: increaseStreak ? 1 : 0 }, currentStreak: { increment: increaseStreak ? 1 : 0 } },
                        };
                        if (diffMap[obj.difficulty])
                            yield prisma.user.update({ where: { id: obj.userId }, data: diffMap[obj.difficulty] });
                    }
                    yield prisma.problem.update({
                        where: { problemURL: obj.problemURL },
                        data: { acceptedSubmissions: { increment: 1 }, totalSubmissions: { increment: 1 } }
                    });
                }
                else {
                    const diffMap = {
                        Easy: { totalSubmissions: { increment: 1 }, totalEasy: { increment: 1 }, skills: pendingSkills, activeDays: { increment: increaseStreak ? 1 : 0 } },
                        Medium: { totalSubmissions: { increment: 1 }, totalMedium: { increment: 1 }, skills: pendingSkills, activeDays: { increment: increaseStreak ? 1 : 0 } },
                        Hard: { totalSubmissions: { increment: 1 }, totalHard: { increment: 1 }, skills: pendingSkills, activeDays: { increment: increaseStreak ? 1 : 0 } },
                    };
                    if (diffMap[obj.difficulty])
                        yield prisma.user.update({ where: { id: obj.userId }, data: diffMap[obj.difficulty] });
                    yield prisma.problem.update({
                        where: { problemURL: obj.problemURL },
                        data: { totalSubmissions: { increment: 1 } }
                    });
                }
            }
            catch (dbError) {
                console.error('[SocketServer] DB error while processing submission:', dbError);
                // Still deliver result to browser even if DB write failed
            }
        }
        // Deliver result to the browser socket
        console.log(`[SocketServer] Emitting codeResponse to browser socket: ${obj.socketId}`);
        io.to(obj.socketId).emit('codeResponse', obj);
    });
}
function main() {
    return __awaiter(this, void 0, void 0, function* () {
        const prisma = prisma_1.globalPrismaClient;
        try {
            // Connect both Redis clients
            yield client.connect();
            console.log('[SocketServer] Connected to Redis (commands)');
            yield subscriber.connect();
            console.log('[SocketServer] Connected to Redis (subscriber)');
            // Keep connections alive
            setInterval(() => { client.ping().catch(console.error); }, 60000);
            setInterval(() => { subscriber.ping().catch(console.error); }, 60000);
            // ── Subscribe to worker results channel ──────────────────────────
            yield subscriber.subscribe('workerResults', (message) => __awaiter(this, void 0, void 0, function* () {
                try {
                    const obj = JSON.parse(message);
                    yield handleWorkerResult(obj, prisma);
                }
                catch (err) {
                    console.error('[SocketServer] Failed to handle workerResults message:', err);
                }
            }));
            console.log('[SocketServer] Subscribed to workerResults channel');
            // ── Browser socket connections ───────────────────────────────────
            io.on('connection', (socket) => {
                console.log(`New client connected: ${socket.id}`);
                socket.on('codeRequestQueue', (req) => {
                    console.log('data received, now sending to worker');
                    client.lPush('submissions', JSON.stringify(req));
                });
                socket.on('disconnect', () => {
                    console.log(`Client disconnected: ${socket.id}`);
                });
            });
        }
        catch (error) {
            console.log(`[SocketServer] Error: ${error}`);
        }
    });
}
main();
server.listen(process.env.PORT, () => console.log('[SocketServer] Running on port ' + process.env.PORT));
