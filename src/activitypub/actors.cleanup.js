'use strict';

const winston = require('winston');

const db = require('../database');
const user = require('../user');
const categories = require('../categories');
const meta = require('../meta');
const batch = require('../batch');
const { getLocalFollowCounts } = require('./actors.followers');

const Cleanup = module.exports;

Cleanup.remove = async (id) => {
    const exists = await db.isSortedSetMember('usersRemote:lastCrawled', id);
    if (!exists) {
        return false;
    }

    let { username, fullname, url, followersUrl } = await user.getUserFields(id, ['username', 'fullname', 'url', 'followersUrl']);
    username = username.toLowerCase();

    const bulkRemove = [
        ['ap.preferredUsername:sorted', `${username}:${id}`],
    ];
    if (fullname) {
        bulkRemove.push(['ap.name:sorted', `${fullname.toLowerCase()}:${id}`]);
    }

    await Promise.all([
        db.sortedSetRemoveBulk(bulkRemove),
        db.deleteObjectField('handle:uid', username),
        db.deleteObjectField('followersUrl:uid', followersUrl),
        db.deleteObjectField('remoteUrl:uid', url),
        db.delete(`userRemote:${id}:keys`),
    ]);

    await Promise.all([
        db.delete(`userRemote:${id}`),
        db.sortedSetRemove('usersRemote:lastCrawled', id),
    ]);
};

Cleanup.removeGroup = async (id) => {
    const exists = await db.isSortedSetMember('usersRemote:lastCrawled', id);
    if (!exists) {
        return false;
    }

    let { slug, name, url, followersUrl } = await categories.getCategoryFields(id, ['slug', 'name', 'url', 'followersUrl']);
    slug = slug.toLowerCase();

    const bulkRemove = [
        ['categories:name', `${slug}:${id}`],
    ];
    if (name) {
        bulkRemove.push(['categories:name', `${name.toLowerCase()}:${id}`]);
    }

    await Promise.all([
        db.sortedSetRemoveBulk(bulkRemove),
        db.deleteObjectField('handle:cid', slug),
        db.deleteObjectField('followersUrl:cid', followersUrl),
        db.deleteObjectField('remoteUrl:cid', url),
        db.delete(`categoryRemote:${id}:keys`),
    ]);

    await Promise.all([
        db.delete(`categoryRemote:${id}`),
        db.sortedSetRemove('usersRemote:lastCrawled', id),
    ]);
};

Cleanup.prune = async () => {
    const activitypub = require('./index');
    activitypub.helpers.log('[actors/prune] Started scheduled pruning of remote user accounts and categories');

    const days = parseInt(meta.config.activitypubUserPruneDays, 10);
    const timestamp = Date.now() - (1000 * 60 * 60 * 24 * days);
    const ids = await db.getSortedSetRangeByScore('usersRemote:lastCrawled', 0, 500, '-inf', timestamp);
    if (!ids.length) {
        activitypub.helpers.log('[actors/prune] No remote actors to prune, all done.');
        return {
            counts: { deleted: 0, missing: 0, preserved: 0 },
            preserved: new Set(),
        };
    }

    activitypub.helpers.log(`[actors/prune] Found ${ids.length} remote actors last crawled more than ${days} days ago`);
    let deletionCount = 0;
    let deletionCountNonExisting = 0;
    let notDeletedDueToLocalContent = 0;
    const preservedIds = [];
    const cleanupUids = [];

    await batch.processArray(ids, async (ids) => {
        const exists = await Promise.all([
            db.exists(ids.map(id => `userRemote:${id}`)),
            db.exists(ids.map(id => `categoryRemote:${id}`)),
        ]);

        let uids = new Set();
        let cids = new Set();
        const missing = new Set();
        ids.forEach((id, idx) => {
            switch (true) {
                case exists[0][idx]: { uids.add(id); break; }
                case exists[1][idx]: { cids.add(id); break; }
                default: { missing.add(id); break; }
            }
        });
        uids = Array.from(uids);
        cids = Array.from(cids);

        const [postCounts, roomCounts, followCounts] = await Promise.all([
            db.sortedSetsCard(uids.map(uid => `uid:${uid}:posts`)),
            db.sortedSetsCard(uids.map(uid => `uid:${uid}:chat:rooms`)),
            getLocalFollowCounts(uids),
        ]);

        await Promise.all(uids.map(async (uid, idx) => {
            const { followers, following } = followCounts[idx];
            const postCount = postCounts[idx];
            const roomCount = roomCounts[idx];
            if ([postCount, roomCount, followers, following].every(metric => metric < 1)) {
                try {
                    await user.deleteAccount(uid);
                    deletionCount += 1;
                } catch (err) {
                    winston.error(`Failed to delete user with uid ${uid}: ${err.stack}`);
                    if (err.message === '[[error:no-user]]') {
                        cleanupUids.push(uid);
                    }
                }
            } else {
                notDeletedDueToLocalContent += 1;
                preservedIds.push(uid);
            }
        }));

        if (cleanupUids.length) {
            await Promise.all([
                db.sortedSetRemove('usersRemote:lastCrawled', cleanupUids),
                db.deleteAll(cleanupUids.map(uid => `userRemote:${uid}`)),
            ]);
            winston.info(`[actors/prune] Cleaned up ${cleanupUids.length} remote users that were not found in the database.`);
        }

        let counts = await categories.getCategoriesFields(cids, ['topic_count']);
        counts = counts.map(count => count.topic_count);
        await Promise.all(cids.map(async (cid, idx) => {
            const topicCount = counts[idx];
            if (topicCount === 0) {
                try {
                    await categories.purge(cid, 0);
                    deletionCount += 1;
                } catch (err) {
                    winston.error(err.stack);
                }
            } else {
                notDeletedDueToLocalContent += 1;
                preservedIds.push(cid);
            }
        }));

        deletionCountNonExisting += missing.size;
        await db.sortedSetRemove('usersRemote:lastCrawled', Array.from(missing));
        const now = Date.now();
        await db.sortedSetAdd('usersRemote:lastCrawled', preservedIds.map(() => now), preservedIds);
    }, { batch: 50, interval: 1000 });

    activitypub.helpers.log(`[actors/prune] ${deletionCount} remote users pruned. ${deletionCountNonExisting} did not exist. ${notDeletedDueToLocalContent} not deleted due to local content`);
    return {
        counts: {
            deleted: deletionCount,
            missing: deletionCountNonExisting,
            preserved: notDeletedDueToLocalContent,
        },
        preserved: new Set(preservedIds),
    };
};