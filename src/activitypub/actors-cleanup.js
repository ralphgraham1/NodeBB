'use strict';

const winston = require('winston');

const db = require('../database');
const meta = require('../meta');
const batch = require('../batch');
const user = require('../user');

const followers = require('./actors-followers');

// Injected by Actors.init() — see actors-followers.js for why.
let activitypub;
let categories;

const ActorsCleanup = module.exports;

ActorsCleanup.init = (activitypubRef, categoriesRef) => {
	activitypub = activitypubRef;
	categories = categoriesRef;
};

ActorsCleanup.remove = async (id) => {
	/**
	 * Remove ActivityPub related metadata pertaining to a remote id
	 *
	 * Note: don't call this directly! It is called as part of user.deleteAccount
	 */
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

ActorsCleanup.removeGroup = async (id) => {
	/**
	 * Remove ActivityPub related metadata pertaining to a remote id
	 *
	 * Note: don't call this directly! It is called as part of categories.purge
	 */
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

ActorsCleanup.prune = async () => {
	/**
	 * Clear out remote user accounts that do not have content on the forum anywhere
	 */
	activitypub.helpers.log('[actors/prune] Started scheduled pruning of remote user accounts and categories');

	const days = parseInt(meta.config.activitypubUserPruneDays, 10);
	const timestamp = Date.now() - (1000 * 60 * 60 * 24 * days);
	const ids = await db.getSortedSetRangeByScore('usersRemote:lastCrawled', 0, 500, '-inf', timestamp);
	if (!ids.length) {
		activitypub.helpers.log('[actors/prune] No remote actors to prune, all done.');
		return {
			counts: {
				deleted: 0,
				missing: 0,
				preserved: 0,
			},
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
				case exists[0][idx]: {
					uids.add(id);
					break;
				}

				case exists[1][idx]: {
					cids.add(id);
					break;
				}

				default: {
					missing.add(id);
					break;
				}
			}
		});
		uids = Array.from(uids);
		cids = Array.from(cids);

		// Remote users
		const [postCounts, roomCounts, followCounts] = await Promise.all([
			db.sortedSetsCard(uids.map(uid => `uid:${uid}:posts`)),
			db.sortedSetsCard(uids.map(uid => `uid:${uid}:chat:rooms`)),
			followers.getLocalFollowCounts(uids),
		]);

		await Promise.all(uids.map(async (uid, idx) => {
			const { followers: followerCount, following } = followCounts[idx];
			const postCount = postCounts[idx];
			const roomCount = roomCounts[idx];
			if ([postCount, roomCount, followerCount, following].every(metric => metric < 1)) {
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

		// Remote categories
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
		// update timestamp in usersRemote:lastCrawled so we don't try to delete users
		// with content over and over
		const now = Date.now();
		await db.sortedSetAdd('usersRemote:lastCrawled', preservedIds.map(() => now), preservedIds);
	}, {
		batch: 50,
		interval: 1000,
	});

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
