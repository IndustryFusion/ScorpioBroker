/*
 * Copyright (c) 2026 IndustryFusion Foundation
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package eu.neclab.ngsildbroker.commons.tools;

import java.net.SocketTimeoutException;
import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeoutException;

import io.netty.channel.ConnectTimeoutException;
import io.smallrye.mutiny.Uni;

/**
 * The time limits of notification connections: how long one notification may take, and how long an endpoint that
 * reached a limit is left alone. The limits are settings (scorpio.notification.*).
 *
 * An endpoint that reached a limit gets no new attempt until a pause has passed: the first pause, doubling up to
 * the longest one, reset by the next answer. An endpoint that answered its last notification pauses only when it
 * reaches a limit twice in a row, so that one slow answer costs it that notification and no other. The more endpoints
 * reach their limit, the longer each of them pauses, so that waiting for all of them together takes at most half of
 * the time. Only an endpoint that has never answered pauses beyond the longest pause for that. The key of an endpoint
 * is its scheme, host and port: all subscriptions to one host share the pause. A notification within the pause fails at once and counts as a failed notification, as for MQTT logins.
 */
public class NotificationLimits {

	/** More endpoints than any platform has; beyond, the oldest knowledge is forgotten instead of kept for ever */
	private static final int MAX_ENDPOINTS = 10000;

	/** What the last notifications to an endpoint came to */
	private static final class State {
		/** It answered, and has reached no limit since */
		static final State ANSWERED = new State(true, 0, 0, 0);

		/** Whether it has ever answered */
		final boolean known;

		/** Limits reached in a row that count for the pause: 0 after the first one of an endpoint that had answered */
		final int failures;
		final long lastLimit;
		final long pausedUntil;

		State(boolean known, int failures, long lastLimit, long pausedUntil) {
			this.known = known;
			this.failures = failures;
			this.lastLimit = lastLimit;
			this.pausedUntil = pausedUntil;
		}
	}

	private final Duration limit;
	private final Duration firstPause;
	private final Duration longestPause;
	private final Map<String, State> endpoints = new ConcurrentHashMap<>();

	public NotificationLimits(Duration limit, Duration firstPause, Duration longestPause) {
		this.limit = limit;
		this.firstPause = firstPause;
		this.longestPause = longestPause;
	}

	/** Whether a failure is a reached time limit, not an answer such as a refused connection */
	public static boolean isTimeLimit(Throwable e) {
		for (Throwable t = e; t != null; t = t.getCause() == t ? null : t.getCause()) {
			if (t instanceof io.smallrye.mutiny.TimeoutException || t instanceof TimeoutException
					|| t instanceof ConnectTimeoutException || t instanceof SocketTimeoutException) {
				return true;
			}
		}
		return false;
	}

	/** One notification, tried again up to three times when it failed with an answer, all of it within the limit */
	public <T> Uni<T> withRetries(URI endpoint, Uni<T> attempt) {
		return once(endpoint, attempt.onFailure(e -> !isTimeLimit(e)).retry().atMost(3));
	}

	/** One notification within the limit, or a failure at once while the endpoint is paused */
	public <T> Uni<T> once(URI endpoint, Uni<T> attempt) {
		String key = endpoint.getScheme() + "://" + endpoint.getHost() + ":" + endpoint.getPort();
		return Uni.createFrom().deferred(() -> {
			long started = System.currentTimeMillis();
			State state = endpoints.get(key);
			if (state != null && started < state.pausedUntil) {
				return Uni.createFrom().failure(new IllegalStateException("the last notification to " + key
						+ " reached its time limit; no new attempt before " + Instant.ofEpochMilli(state.pausedUntil)));
			}
			return attempt.ifNoItem().after(limit).fail()
					.onItem().invoke(() -> endpoints.put(key, State.ANSWERED))
					.onFailure(NotificationLimits::isTimeLimit).invoke(() -> limitReached(key, started));
		});
	}

	private void limitReached(String key, long started) {
		if (longestPause.isZero()) {
			return;
		}
		long now = System.currentTimeMillis();
		forget(now);
		long othersPausing = endpoints.entrySet().stream()
				.filter(e -> e.getValue().pausedUntil > 0 && !expired(e.getValue(), now) && !e.getKey().equals(key)).count();
		// twice the time it takes to wait for each of the others once
		long shared = 2 * limit.toMillis() * othersPausing;
		endpoints.compute(key, (k, old) -> {
			if (old == State.ANSWERED) {
				return new State(true, 0, now, 0);
			}
			// notifications that were under way together reach the limit together: one failure, not one each
			if (old != null && started < old.lastLimit) {
				return old;
			}
			int failures = old == null ? 1 : old.failures + 1;
			long length = Math.min(longestPause.toMillis(), firstPause.toMillis() << Math.min(failures - 1, 16));
			boolean known = old != null && old.known;
			return new State(known, failures, now, now + (known ? length : Math.max(length, shared)));
		});
	}

	/** Nobody has notified the endpoint for a while after its pause, as its subscription is gone: it counts no more */
	private boolean expired(State s, long now) {
		return s.pausedUntil > 0 && s.pausedUntil + longestPause.toMillis() < now;
	}

	/** Expired endpoints are forgotten, but not that an endpoint has answered */
	private void forget(long now) {
		endpoints.values().removeIf(s -> !s.known && expired(s, now));
		if (endpoints.size() > MAX_ENDPOINTS) {
			endpoints.values().removeIf(s -> s.pausedUntil < now);
		}
	}

}
