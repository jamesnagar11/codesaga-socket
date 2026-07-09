import express from 'express'
import { Server } from 'socket.io'
import { createServer } from 'node:http'
import { createClient } from 'redis'
import dotenv from 'dotenv'
import { ClientToServerEvents, codeRequest, InterServerEvents, ServerToClientEvents, SocketData } from './types'
import { globalPrismaClient } from './lib/prisma'
dotenv.config()

const app = express()
const server = createServer(app)
const io = new Server<
    ServerToClientEvents,
    ClientToServerEvents,
    InterServerEvents,
    SocketData
>(server, {
    cors: {
        origin: `${process.env.NEXT_URL}`,
        credentials: true,
        methods: ['GET', 'POST', 'PUT']
    }
})

// ─── Redis client for lPush / regular commands ────────────────────────────
const client = createClient({
    url: process.env.REDIS_URL,
    socket: {
        reconnectStrategy: retries => {
            if (retries > 5) return new Error('Too many retries')
            return Math.min(retries * 50, 500)
        }
    }
})

// ─── Separate Redis client for SUBSCRIBE (pub/sub clients are read-only) ─
const subscriber = createClient({
    url: process.env.REDIS_URL,
    socket: {
        reconnectStrategy: retries => {
            if (retries > 5) return new Error('Too many retries (subscriber)')
            return Math.min(retries * 50, 500)
        }
    }
})

app.get('/', (req, res) => {
    res.send("Hello there")
})

app.get('/health', (req, res) => {
    res.send("Healthy")
})

client.on('error', (err) => { console.error('Redis Client Error:', err) })
subscriber.on('error', (err) => { console.error('Redis Subscriber Error:', err) })

// ─── Handle a completed job result from the worker ───────────────────────
async function handleWorkerResult(obj: any, prisma: any) {
    console.log(`[SocketServer] Worker result received — socketId: ${obj.socketId}, status: ${obj.status}`)

    // If this was a submit, write to DB first
    if (obj.runnerType === 'submit') {
        const submitStatus = obj.status.includes('Accepted') ? 'Accepted'
            : obj.status.includes('Wrong Answer') ? 'Wrong Answer'
            : obj.status.includes('Compilation Error') ? 'Compilation Error'
            : obj.status.includes('Runtime Error') ? 'Runtime Error'
            : obj.status.includes('TLE') ? 'Time Limit Reached'
            : 'Unknown'

        let submissionDate = new Date(obj.submissionTime)
        let today = new Date(Date.UTC(submissionDate.getUTCFullYear(), submissionDate.getUTCMonth(), submissionDate.getUTCDate()))
        let firstDayOfMonth = new Date(Date.UTC(submissionDate.getUTCFullYear(), submissionDate.getUTCMonth(), 1))

        try {
            await prisma.monthlyActivity.upsert({
                where: { userId_date: { userId: obj.userId, date: firstDayOfMonth } },
                update: {},
                create: { userId: obj.userId, date: firstDayOfMonth }
            })
            const userDailyActivity = await prisma.dailyActivity.findUnique({
                where: { userId_date: { userId: obj.userId, date: today } },
                select: { acceptedSubmissions: true }
            })
            const increaseStreak = ((!userDailyActivity && submitStatus === 'Accepted') || (userDailyActivity && userDailyActivity.acceptedSubmissions === 0)) ? true : false
            if (increaseStreak) {
                await prisma.notification.create({
                    data: { userId: obj.userId, message: 'Successfully Completed Daily Challenge' }
                })
            }
            await prisma.dailyActivity.upsert({
                where: { userId_date: { userId: obj.userId, date: today } },
                update: submitStatus === 'Accepted'
                    ? { totalSubmissions: { increment: 1 }, acceptedSubmissions: { increment: 1 } }
                    : { totalSubmissions: { increment: 1 } },
                create: {
                    userId: obj.userId, date: today, totalSubmissions: 1,
                    acceptedSubmissions: submitStatus === 'Accepted' ? 1 : 0, month: firstDayOfMonth
                }
            })
            await prisma.submission.create({
                data: {
                    userId: obj.userId, problemURL: obj.problemURL, code: obj.code,
                    language: obj.language, status: submitStatus,
                    submittedAt: obj.submissionTime, today: today
                }
            })
            const res = await prisma.user.findUnique({
                where: { id: obj.userId },
                select: { solvedProblems: true, skills: true }
            })
            let alreadySolved = false
            if (res && res.solvedProblems) {
                for (const p of res.solvedProblems) {
                    if (p === obj.problemURL) { alreadySolved = true; break }
                }
            }
            let pendingSkills = [...new Set([...(res?.skills || []), ...(obj?.topics || [])])]
            if (submitStatus === 'Accepted') {
                if (alreadySolved) {
                    const diffMap: Record<string, any> = {
                        Easy:   { duplicateTotalSubmissions: { increment: 1 }, duplicateAcceptedSubmissions: { increment: 1 }, duplicateAcceptedEasy:   { increment: 1 }, duplicateTotalEasy:   { increment: 1 }, skills: pendingSkills, activeDays: { increment: increaseStreak ? 1 : 0 }, currentStreak: { increment: increaseStreak ? 1 : 0 } },
                        Medium: { duplicateTotalSubmissions: { increment: 1 }, duplicateAcceptedSubmissions: { increment: 1 }, duplicateAcceptedMedium: { increment: 1 }, duplicateTotalMedium: { increment: 1 }, skills: pendingSkills, activeDays: { increment: increaseStreak ? 1 : 0 }, currentStreak: { increment: increaseStreak ? 1 : 0 } },
                        Hard:   { duplicateTotalSubmissions: { increment: 1 }, duplicateAcceptedSubmissions: { increment: 1 }, duplicateAcceptedHard:   { increment: 1 }, duplicateTotalHard:   { increment: 1 }, skills: pendingSkills, activeDays: { increment: increaseStreak ? 1 : 0 }, currentStreak: { increment: increaseStreak ? 1 : 0 } },
                    }
                    if (diffMap[obj.difficulty]) await prisma.user.update({ where: { id: obj.userId }, data: diffMap[obj.difficulty] })
                } else {
                    const diffMap: Record<string, any> = {
                        Easy:   { solvedProblems: { push: obj.problemURL }, totalSubmissions: { increment: 1 }, acceptedSubmissions: { increment: 1 }, acceptedEasy:   { increment: 1 }, totalEasy:   { increment: 1 }, activeDays: { increment: increaseStreak ? 1 : 0 }, currentStreak: { increment: increaseStreak ? 1 : 0 } },
                        Medium: { solvedProblems: { push: obj.problemURL }, totalSubmissions: { increment: 1 }, acceptedSubmissions: { increment: 1 }, acceptedMedium: { increment: 1 }, totalMedium: { increment: 1 }, activeDays: { increment: increaseStreak ? 1 : 0 }, currentStreak: { increment: increaseStreak ? 1 : 0 } },
                        Hard:   { solvedProblems: { push: obj.problemURL }, totalSubmissions: { increment: 1 }, acceptedSubmissions: { increment: 1 }, acceptedHard:   { increment: 1 }, totalHard:   { increment: 1 }, activeDays: { increment: increaseStreak ? 1 : 0 }, currentStreak: { increment: increaseStreak ? 1 : 0 } },
                    }
                    if (diffMap[obj.difficulty]) await prisma.user.update({ where: { id: obj.userId }, data: diffMap[obj.difficulty] })
                }
                await prisma.problem.update({
                    where: { problemURL: obj.problemURL },
                    data: { acceptedSubmissions: { increment: 1 }, totalSubmissions: { increment: 1 } }
                })
            } else {
                const diffMap: Record<string, any> = {
                    Easy:   { totalSubmissions: { increment: 1 }, totalEasy:   { increment: 1 }, skills: pendingSkills, activeDays: { increment: increaseStreak ? 1 : 0 } },
                    Medium: { totalSubmissions: { increment: 1 }, totalMedium: { increment: 1 }, skills: pendingSkills, activeDays: { increment: increaseStreak ? 1 : 0 } },
                    Hard:   { totalSubmissions: { increment: 1 }, totalHard:   { increment: 1 }, skills: pendingSkills, activeDays: { increment: increaseStreak ? 1 : 0 } },
                }
                if (diffMap[obj.difficulty]) await prisma.user.update({ where: { id: obj.userId }, data: diffMap[obj.difficulty] })
                await prisma.problem.update({
                    where: { problemURL: obj.problemURL },
                    data: { totalSubmissions: { increment: 1 } }
                })
            }
        } catch (dbError) {
            console.error('[SocketServer] DB error while processing submission:', dbError)
            // Still deliver result to browser even if DB write failed
        }
    }

    // Deliver result to the browser socket
    console.log(`[SocketServer] Emitting codeResponse to browser socket: ${obj.socketId}`)
    io.to(obj.socketId).emit('codeResponse', obj)
}

async function main() {
    const prisma = globalPrismaClient
    try {
        // Connect both Redis clients
        await client.connect()
        console.log('[SocketServer] Connected to Redis (commands)')

        await subscriber.connect()
        console.log('[SocketServer] Connected to Redis (subscriber)')

        // Keep connections alive
        setInterval(() => { client.ping().catch(console.error) }, 60000)
        setInterval(() => { subscriber.ping().catch(console.error) }, 60000)

        // ── Subscribe to worker results channel ──────────────────────────
        await subscriber.subscribe('workerResults', async (message) => {
            try {
                const obj = JSON.parse(message)
                await handleWorkerResult(obj, prisma)
            } catch (err) {
                console.error('[SocketServer] Failed to handle workerResults message:', err)
            }
        })
        console.log('[SocketServer] Subscribed to workerResults channel')

        // ── Browser socket connections ───────────────────────────────────
        io.on('connection', (socket) => {
            console.log(`New client connected: ${socket.id}`)

            socket.on('codeRequestQueue', (req: codeRequest) => {
                console.log('data received, now sending to worker')
                client.lPush('submissions', JSON.stringify(req))
            })

            socket.on('disconnect', () => {
                console.log(`Client disconnected: ${socket.id}`)
            })
        })

    } catch (error) {
        console.log(`[SocketServer] Error: ${error}`)
    }
}

main()

server.listen(process.env.PORT, () => console.log('[SocketServer] Running on port ' + process.env.PORT))