'use strict';

const _ = require('lodash');

const db = require('../database');
const user = require('../user');
const categories = require('../categories');
const utils = require('../utils');
const TTLCache = require('../cache/ttl');

const followerCache = TTLCache({
    name: 'ap-follower-cache',
    max: 5000,
    ttl: 1000 * 60 * 60, // 1 hour
});

const Followers = module.exports;

Followers.getFollowers = async (id) => {
    let response = followerCache.get(id);
    if (response) {
        return response;
    }

    response = {
        uids: new Set(),
        cids: new Set(),
    };

    const [isUser, isCategory] = await Promise.all([
        user.exists(id),
        categories.exists(id),
    ]);

    if (isUser) {
        const members = await db.getSortedSetMembers(`followersRemote:${id}`);
        members.forEach((id) => {
            if (id.startsWith('cid|') && utils.isNumber(id.slice(4))) {
                response.cids.add(parseInt(id.slice(4), 10));
            } else {
                response.uids.add(utils.isNumber(id) ? parseInt(id, 10) : id);
            }
        });
    } else if (isCategory) {
        const members = await db.getSortedSetRangeByScore(`cid:${id}:uid:watch:state`, 0, -1, categories.watchStates.tracking, categories.watchStates.watching);
        members.forEach((uid) => {
            response.uids.add(uid);
        });

        const cids = await db.getSortedSetMembers(`followersRemote:${id}`);
        cids.forEach((id) => {
            if (id.startsWith('cid|') && utils.isNumber(id.slice(4))) {
                response.cids.add(parseInt(id.slice(4), 10));
            }
        });
    }

    followerCache.set(id, response);
    return response;
};

Followers.getLocalFollowCounts = async (actors) => {
    const isArray = Array.isArray(actors);
    if (!isArray) {
        actors = [actors];
    }

    const validActors = actors.filter(actor => actor && typeof actor === 'string');
    const followerKeys = validActors.map(actor => `followersRemote:${actor}`);
    const followingKeys = validActors.map(actor => `followingRemote:${actor}`);

    const [followersCounts, followingCounts] = await Promise.all([
        db.sortedSetsCard(followerKeys),
        db.sortedSetsCard(followingKeys),
    ]);

    const actorToCounts = _.zipObject(validActors, validActors.map(
        (a, idx) => ({ followers: followersCounts[idx], following: followingCounts[idx] })
    ));

    const results = actors.map((actor) => {
        if (!actorToCounts.hasOwnProperty(actor)) {
            return { followers: 0, following: 0 };
        }
        return {
            followers: actorToCounts[actor].followers,
            following: actorToCounts[actor].following,
        };
    });

    return isArray ? results : results[0];
};