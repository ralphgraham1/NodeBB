'use strict';

const nconf = require('nconf');

const db = require('../database');
const meta = require('../meta');
const user = require('../user');
const utils = require('../utils');
const TTLCache = require('../cache/ttl');

const followers = require('./actors-followers');
const cleanup = require('./actors-cleanup');

const failedWebfingerCache = TTLCache({
	name: 'ap-failed-webfinger-cache',
	max: 5000,
	ttl: 1000 * 60 * 10, // 10 minutes
});

// Injected via Actors.init(), called once by activitypub/index.js right after
// requiring this module. Actors needs a handful of services (activitypub.get,
// activitypub.helpers, activitypub.mocks, activitypub._constants) that live on
// the activitypub aggregator module, which is itself what requires *this* file
// — a genuine circular relationship, not just an import-order accident.
//
// The previous approach (`module.parent.exports`) resolved this at require-time
// by reaching into whichever module happened to require actors.js first, which
// is fragile (relies on this file only ever being required by activitypub/index.js)
// and invisible to static tooling. Passing the reference in explicitly avoids both
// problems, and — unlike replacing it with a `require('./index')` call — doesn't
// add a *new* static require edge for dependency-cruiser to flag as circular.
let activitypub;
let categories;

const Actors = module.exports;

Actors.init = (activitypubRef, categoriesRef) => {
	activitypub = activitypubRef;
	categories = categoriesRef;
	followers.init(activitypubRef, categoriesRef);
	cleanup.init(activitypubRef, categoriesRef);
};

Actors._followerCache = followers._followerCache;
Actors.getFollowers = followers.getFollowers;
Actors.getLocalFollowCounts = followers.getLocalFollowCounts;
Actors.remove = cleanup.remove;
Actors.removeGroup = cleanup.removeGroup;
Actors.prune = cleanup.prune;

Actors.qualify = async (ids, options = {}) => {
	/**
	 * Sanity-checks, cache handling, webfinger translations, so that only
	 * an array of actor uris are handled by assert/assertGroup.
	 *
	 * This method is only called by assert/assertGroup (at least in core.)
	 */

	// Handle single values
	if (!Array.isArray(ids)) {
		ids = [ids];
	}
	if (!ids.length) {
		return false;
	}
	// Existance in failure cache is automatic assertion failure
	if (ids.some(id => failedWebfingerCache.has(id))) {
		return false;
	}

	// Filter out uids if passed in
	ids = ids.filter(id => !utils.isNumber(id));

	// Filter out constants
	ids = ids.filter(id => !activitypub._constants.acceptablePublicAddresses.includes(id));

	// Translate webfinger handles to uris
	ids = (await Promise.all(ids.map(async (id) => {
		const originalId = id;
		if (activitypub.helpers.isWebfinger(id)) {
			const host = id.replace(/^(acct:|@)/, '').split('@')[1];
			if (host === nconf.get('url_parsed').host) { // do not assert loopback ids
				return 'loopback';
			}

			({ actorUri: id } = await activitypub.helpers.query(id));
		}
		// ensure the final id is a valid URI
		if (!id || !activitypub.helpers.isUri(id)) {
			failedWebfingerCache.set(originalId, true);
			return;
		}
		return id;
	})));

	// Webfinger failures = assertion failure
	if (!ids.length || !ids.every(Boolean)) {
		return false;
	}

	// Filter out loopback uris
	if (!meta.config.activitypubAllowLoopback) {
		ids = ids.filter(uri => uri !== 'loopback' && new URL(uri).host !== nconf.get('url_parsed').host);
	}

	// Separate those who need migration from user to category
	const migrate = new Set();
	if (options.qualifyGroup) {
		const exists = await db.exists(ids.map(id => `userRemote:${id}`));
		ids.forEach((id, idx) => {
			if (exists[idx]) {
				migrate.add(id);
			}
		});
	}

	// Only assert those who haven't been seen recently (configurable), unless update flag passed in (force refresh)
	if (!options.update) {
		const upperBound = Date.now() - (1000 * 60 * 60 * 24 * meta.config.activitypubUserPruneDays);
		const lastCrawled = await db.sortedSetScores('usersRemote:lastCrawled', ids.map(id => ((typeof id === 'object' && id.hasOwnProperty('id')) ? id.id : id)));
		ids = ids.filter((id, idx) => {
			const timestamp = lastCrawled[idx];
			return migrate.has(id) || !timestamp || timestamp < upperBound;
		});
	}

	return ids;
};

Actors.assert = async (ids, options = {}) => {
	/**
	 * Ensures that the passed in ids or webfinger handles are stored in database.
	 * Options:
	 *   - update: boolean, forces re-fetch/process of the resolved id
	 * Return one of:
	 *   - An array of newly processed ids
	 *   - false: if input incorrect (or webfinger handle cannot resolve)
	 *   - true: no new IDs processed; all passed-in IDs present.
	 */

	ids = await Actors.qualify(ids, options);
	if (!ids || !ids.length) {
		return ids;
	}

	activitypub.helpers.log(`[activitypub/actors] Asserting ${ids.length} actor(s)`);

	// NOTE: MAKE SURE EVERY DB ADDITION HAS A CORRESPONDING REMOVAL IN ACTORS.REMOVE!

	const urlMap = new Map();
	const followersUrlMap = new Map();
	const pubKeysMap = new Map();
	const categories = new Set();
	let actors = await Promise.all(ids.map(async (id) => {
		try {
			activitypub.helpers.log(`[activitypub/actors] Processing ${id}`);
			const actor = (typeof id === 'object' && id.hasOwnProperty('id')) ? id : await activitypub.get('uid', 0, id, { cache: process.env.CI === 'true' });
			// webfinger backreference check
			const { hostname: domain } = new URL(id);
			const { actorUri: canonicalId } = await activitypub.helpers.query(`${actor.preferredUsername}@${domain}`);
			if (id !== canonicalId) {
				return null;
			}


			let typeOk = false;
			if (Array.isArray(actor.type)) {
				typeOk = actor.type.some(type => activitypub._constants.acceptableActorTypes.has(type));
				if (!typeOk && actor.type.some(type => activitypub._constants.acceptableGroupTypes.has(type))) {
					categories.add(actor.id);
				}
			} else {
				typeOk = activitypub._constants.acceptableActorTypes.has(actor.type);
				if (!typeOk && activitypub._constants.acceptableGroupTypes.has(actor.type)) {
					categories.add(actor.id);
				}
			}

			if (
				!typeOk ||
				!activitypub._constants.requiredActorProps.every(prop => actor.hasOwnProperty(prop))
			) {
				return null;
			}

			// Follow counts
			try {
				const [followers, following] = await Promise.all([
					actor.followers ? activitypub.get('uid', 0, actor.followers) : { totalItems: 0 },
					actor.following ? activitypub.get('uid', 0, actor.following) : { totalItems: 0 },
				]);
				actor.followerCount = followers.totalItems;
				actor.followingCount = following.totalItems;
			} catch (e) {
				// no action required
				activitypub.helpers.log(`[activitypub/actor.assert] Unable to retrieve follower counts for ${actor.id}`);
			}
			// Save url for backreference
			const url = Array.isArray(actor.url) ? actor.url.shift() : actor.url;
			if (url && url !== actor.id) {
				urlMap.set(url, actor.id);
			}

			// Save followers url for backreference
			if (actor.hasOwnProperty('followers') && activitypub.helpers.isUri(actor.followers)) {
				followersUrlMap.set(actor.followers, actor.id);
			}

			// Public keys
			pubKeysMap.set(actor.id, actor.publicKey);

			return actor;
		} catch (e) {
			if (e.code === 'ap_get_410') {
				const exists = await user.exists(id);
				if (exists) {
					try {
						await user.deleteAccount(id);
					} catch (e) {
						await Actors.remove(id);
					}
				}
			}

			return null;
		}
	}));
	actors = actors.filter(Boolean); // remove unresolvable actors
	if (!actors.length && !categories.size) {
		return [];
	}

	// Build userData object for storage
	const profiles = (await activitypub.mocks.profile(actors)).filter(Boolean);
	const now = Date.now();

	const bulkSet = profiles.reduce((memo, profile) => {
		const key = `userRemote:${profile.uid}`;
		memo.push([key, profile], [`${key}:keys`, pubKeysMap.get(profile.uid)]);
		return memo;
	}, []);
	if (urlMap.size) {
		bulkSet.push(['remoteUrl:uid', Object.fromEntries(urlMap)]);
	}
	if (followersUrlMap.size) {
		bulkSet.push(['followersUrl:uid', Object.fromEntries(followersUrlMap)]);
	}

	const exists = await db.isSortedSetMembers('usersRemote:lastCrawled', profiles.map(p => p.uid));
	const uidsForCurrent = profiles.map((p, idx) => (exists[idx] ? p.uid : 0));
	const current = await user.getUsersFields(uidsForCurrent, ['username', 'fullname']);
	const queries = profiles.reduce((memo, profile, idx) => {
		const { username, fullname } = current[idx];

		if (options.update || username !== profile.username) {
			if (uidsForCurrent[idx] !== 0) {
				memo.searchRemove.push(['ap.preferredUsername:sorted', `${username.toLowerCase()}:${profile.uid}`]);
				memo.handleRemove.push(username.toLowerCase());
			}

			memo.searchAdd.push(['ap.preferredUsername:sorted', 0, `${profile.username.toLowerCase()}:${profile.uid}`]);
			memo.handleAdd[profile.username.toLowerCase()] = profile.uid;
		}

		if (options.update || (profile.fullname && fullname !== profile.fullname)) {
			if (fullname && uidsForCurrent[idx] !== 0) {
				memo.searchRemove.push(['ap.name:sorted', `${fullname.toLowerCase()}:${profile.uid}`]);
			}

			memo.searchAdd.push(['ap.name:sorted', 0, `${profile.fullname.toLowerCase()}:${profile.uid}`]);
		}

		return memo;
	}, { searchRemove: [], searchAdd: [], handleRemove: [], handleAdd: {} });

	// Removals
	await Promise.all([
		db.sortedSetRemoveBulk(queries.searchRemove),
		db.deleteObjectFields('handle:uid', queries.handleRemove),
	]);

	// Additions
	await Promise.all([
		db.setObjectBulk(bulkSet),
		db.sortedSetAdd('usersRemote:lastCrawled', profiles.map(() => now), profiles.map(p => p.uid)),
		db.sortedSetAddBulk(queries.searchAdd),
		db.setObject('handle:uid', queries.handleAdd),
	]);

	// Handle any actors that should be asserted as a group instead
	if (categories.size) {
		const assertion = await Actors.assertGroup(Array.from(categories), options);
		if (assertion === false) {
			return false;
		} else if (Array.isArray(assertion)) {
			return [...actors, ...assertion];
		}

		// otherwise, assertGroup returned true and output can be safely ignored.
	}

	return actors;
};

Actors.assertGroup = async (ids, options = {}) => {
	/**
	 * Ensures that the passed in ids or webfinger handles are stored in database.
	 * Options:
	 *   - update: boolean, forces re-fetch/process of the resolved id
	 * Return one of:
	 *   - An array of newly processed ids
	 *   - false: if input incorrect (or webfinger handle cannot resolve)
	 *   - true: no new IDs processed; all passed-in IDs present.
	 */

	ids = await Actors.qualify(ids, {
		qualifyGroup: true,
		...options,
	});
	if (!ids) {
		return ids;
	}

	activitypub.helpers.log(`[activitypub/actors] Asserting ${ids.length} group(s)`);

	// NOTE: MAKE SURE EVERY DB ADDITION HAS A CORRESPONDING REMOVAL IN ACTORS.REMOVEGROUP!

	const urlMap = new Map();
	const followersUrlMap = new Map();
	const pubKeysMap = new Map();
	let groups = await Promise.all(ids.map(async (id) => {
		try {
			activitypub.helpers.log(`[activitypub/actors] Processing group ${id}`);
			const actor = (typeof id === 'object' && id.hasOwnProperty('id')) ? id : await activitypub.get('uid', 0, id, { cache: process.env.CI === 'true' });

			// webfinger backreference check
			const { hostname: domain } = new URL(id);
			const { actorUri: canonicalId } = await activitypub.helpers.query(`${actor.preferredUsername}@${domain}`);
			if (id !== canonicalId) {
				return null;
			}

			const typeOk = Array.isArray(actor.type) ?
				actor.type.some(type => activitypub._constants.acceptableGroupTypes.has(type)) :
				activitypub._constants.acceptableGroupTypes.has(actor.type);

			if (
				!typeOk ||
				!activitypub._constants.requiredActorProps.every(prop => actor.hasOwnProperty(prop))
			) {
				return null;
			}

			// Save url for backreference
			const url = Array.isArray(actor.url) ? actor.url.shift() : actor.url;
			if (url && url !== actor.id) {
				urlMap.set(url, actor.id);
			}

			// Save followers url for backreference
			if (actor.hasOwnProperty('followers') && activitypub.helpers.isUri(actor.followers)) {
				followersUrlMap.set(actor.followers, actor.id);
			}

			// Public keys
			pubKeysMap.set(actor.id, actor.publicKey);

			return actor;
		} catch (e) {
			if (e.code === 'ap_get_410') {
				const exists = await categories.exists(id);
				if (exists) {
					await categories.purge(id, 0);
				}
			}

			return null;
		}
	}));
	groups = groups.filter(Boolean); // remove unresolvable actors

	// Build categoryData object for storage
	const categoryObjs = (await activitypub.mocks.category(groups)).filter(Boolean);
	const now = Date.now();

	const bulkSet = categoryObjs.reduce((memo, category) => {
		const key = `categoryRemote:${category.cid}`;
		memo.push([key, category], [`${key}:keys`, pubKeysMap.get(category.cid)]);
		return memo;
	}, []);
	if (urlMap.size) {
		bulkSet.push(['remoteUrl:cid', Object.fromEntries(urlMap)]);
	}
	if (followersUrlMap.size) {
		bulkSet.push(['followersUrl:cid', Object.fromEntries(followersUrlMap)]);
	}

	const exists = await db.isSortedSetMembers('usersRemote:lastCrawled', categoryObjs.map(p => p.cid));
	const cidsForCurrent = categoryObjs.map((p, idx) => (exists[idx] ? p.cid : 0));
	const current = await categories.getCategoriesFields(cidsForCurrent, ['slug']);
	const queries = categoryObjs.reduce((memo, profile, idx) => {
		const { slug, name } = current[idx];

		if (options.update || slug !== profile.slug) {
			if (cidsForCurrent[idx] !== 0 && slug) {
				// memo.searchRemove.push(['ap.preferredUsername:sorted', `${slug.toLowerCase()}:${profile.uid}`]);
				memo.handleRemove.push(slug.toLowerCase());
			}

			memo.searchAdd.push(['categories:name', 0, `${profile.slug.slice(0, 200).toLowerCase()}:${profile.cid}`]);
			memo.handleAdd[profile.slug.toLowerCase()] = profile.cid;
		}

		if (options.update || (profile.name && name !== profile.name)) {
			if (name && cidsForCurrent[idx] !== 0) {
				memo.searchRemove.push(['categories:name', `${name.toLowerCase()}:${profile.cid}`]);
			}

			memo.searchAdd.push(['categories:name', 0, `${profile.name.toLowerCase()}:${profile.cid}`]);
		}

		return memo;
	}, { searchRemove: [], searchAdd: [], handleRemove: [], handleAdd: {} });

	// Removals
	await Promise.all([
		db.sortedSetRemoveBulk(queries.searchRemove),
		db.deleteObjectFields('handle:cid', queries.handleRemove),
	]);

	// Privilege mask
	const [masksAdd, masksRemove] = categoryObjs.reduce(([add, remove], category) => {
		(category?._activitypub?.postingRestrictedToMods ? add : remove).push(`cid:${category.cid}:privilegeMask`);
		return [add, remove];
	}, [[], []]);

	await Promise.all([
		db.setObjectBulk(bulkSet),
		db.sortedSetAdd('usersRemote:lastCrawled', groups.map(() => now), groups.map(p => p.id)),
		db.sortedSetAddBulk(queries.searchAdd),
		db.setObject('handle:cid', queries.handleAdd),
		db.setsAdd(masksAdd, 'topics:create'),
		db.setsRemove(masksRemove, 'topics:create'),
	]);

	return categoryObjs;
};
