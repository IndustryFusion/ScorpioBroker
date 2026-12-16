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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.ConnectException;
import java.net.URI;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import org.junit.jupiter.api.Test;

import io.netty.channel.ConnectTimeoutException;
import io.smallrye.mutiny.TimeoutException;
import io.smallrye.mutiny.Uni;

/** The time limits of notification connections */
public class NotificationLimitsTest {

	private static final URI ENDPOINT = URI.create("http://endpoint.example:8080/notify");
	private static final Duration WAIT = Duration.ofSeconds(5);

	private final AtomicInteger attempts = new AtomicInteger();
	private final NotificationLimits limits = new NotificationLimits(Duration.ofMillis(200), Duration.ofMillis(400),
			Duration.ofMillis(1000));

	private Uni<String> attempt(Uni<String> outcome) {
		return Uni.createFrom().deferred(() -> {
			attempts.incrementAndGet();
			return outcome;
		});
	}

	private Throwable failure(URI endpoint, Uni<String> outcome) {
		return assertThrows(Throwable.class, () -> limits.withRetries(endpoint, attempt(outcome)).await().atMost(WAIT));
	}

	@Test
	public void anAnswerPassesThrough() {
		assertEquals("ok", limits.withRetries(ENDPOINT, attempt(Uni.createFrom().item("ok"))).await().atMost(WAIT));
		assertEquals(1, attempts.get());
	}

	@Test
	public void aRefusedConnectionIsTriedFourTimesAndNotPaused() {
		failure(ENDPOINT, Uni.createFrom().failure(new ConnectException("refused")));
		assertEquals(4, attempts.get());
		assertEquals("ok", limits.withRetries(ENDPOINT, attempt(Uni.createFrom().item("ok"))).await().atMost(WAIT));
	}

	@Test
	public void aNotificationEndsAtItsLimit() {
		long start = System.currentTimeMillis();
		assertTrue(NotificationLimits.isTimeLimit(failure(ENDPOINT, Uni.createFrom().nothing())));
		long took = System.currentTimeMillis() - start;
		assertTrue(took >= 200 && took < 2000, took + " ms");
		assertEquals(1, attempts.get());
	}

	@Test
	public void aConnectLimitIsNotTriedAgainAtOnce() {
		failure(ENDPOINT, Uni.createFrom().failure(new ConnectTimeoutException("no connection in time")));
		assertEquals(1, attempts.get());
	}

	private String answer(URI endpoint) {
		return limits.withRetries(endpoint, attempt(Uni.createFrom().item("ok"))).await().atMost(WAIT);
	}

	@Test
	public void anEndpointThatReachedALimitIsPausedAndThenTriedAgain() throws Exception {
		failure(ENDPOINT, Uni.createFrom().nothing());
		long start = System.currentTimeMillis();
		for (int i = 0; i < 10; i++) {
			assertFalse(NotificationLimits.isTimeLimit(failure(ENDPOINT, Uni.createFrom().item("not asked"))));
		}
		assertTrue(System.currentTimeMillis() - start < 200, "a notification within the pause fails at once");
		assertEquals(1, attempts.get());

		Thread.sleep(450);
		assertEquals("ok", answer(ENDPOINT));
	}

	@Test
	public void oneSlowAnswerOfAnEndpointThatAnsweredCostsOneNotification() {
		for (int i = 0; i < 3; i++) {
			assertEquals("ok", answer(ENDPOINT));
			failure(ENDPOINT, Uni.createFrom().nothing());
			assertEquals("ok", answer(ENDPOINT), "no pause after one limit");
		}
		assertEquals(9, attempts.get());
	}

	@Test
	public void anEndpointThatAnsweredPausesAfterTwoLimitsInARow() throws Exception {
		assertEquals("ok", answer(ENDPOINT));
		failure(ENDPOINT, Uni.createFrom().nothing());
		failure(ENDPOINT, Uni.createFrom().nothing());
		assertEquals(3, attempts.get());
		failure(ENDPOINT, Uni.createFrom().item("not asked"));
		assertEquals(3, attempts.get(), "paused");
		// with the first pause, not a doubled one
		Thread.sleep(450);
		assertEquals("ok", answer(ENDPOINT));
	}

	@Test
	public void severalNotificationsThatReachTheLimitTogetherAreOneLimitOfAnEndpointThatAnswered() {
		assertEquals("ok", answer(ENDPOINT));
		Uni.join().all(limits.withRetries(ENDPOINT, attempt(Uni.createFrom().nothing())),
				limits.withRetries(ENDPOINT, attempt(Uni.createFrom().nothing())),
				limits.withRetries(ENDPOINT, attempt(Uni.createFrom().nothing()))).andCollectFailures().onFailure()
				.recoverWithNull().await().atMost(WAIT);
		assertEquals("ok", answer(ENDPOINT));
	}

	/** Ten endpoints that never answer reach the limit together */
	private void tenNeverAnswer() {
		Uni.join().all(IntStream.range(0, 10)
				.mapToObj(i -> limits.withRetries(URI.create("http://never" + i + ".example/"),
						attempt(Uni.createFrom().nothing())))
				.toList()).andCollectFailures().onFailure().recoverWithNull().await().atMost(WAIT);
	}

	@Test
	public void anEndpointThatAnsweredPausesForTheLongestPauseAtMost() throws Exception {
		assertEquals("ok", answer(ENDPOINT));
		tenNeverAnswer();
		failure(ENDPOINT, Uni.createFrom().nothing());
		failure(ENDPOINT, Uni.createFrom().nothing());
		// one that has never answered takes the others into account: 2 * 200 ms for each
		URI never = URI.create("http://never.example/");
		failure(never, Uni.createFrom().nothing());
		Thread.sleep(1050);
		int before = attempts.get();
		failure(never, Uni.createFrom().item("not asked"));
		assertEquals(before, attempts.get(), "still paused");
		assertEquals("ok", answer(ENDPOINT));
	}

	@Test
	public void anEndpointThatAnsweredIsKnownAlsoLongAfterItsPause() throws Exception {
		assertEquals("ok", answer(ENDPOINT));
		failure(ENDPOINT, Uni.createFrom().nothing());
		failure(ENDPOINT, Uni.createFrom().nothing());
		// its pause and the longest pause after it
		Thread.sleep(1600);
		tenNeverAnswer();
		failure(ENDPOINT, Uni.createFrom().nothing());
		Thread.sleep(1050);
		assertEquals("ok", answer(ENDPOINT));
	}

	@Test
	public void thePauseDoublesUpToTheLongest() throws Exception {
		failure(ENDPOINT, Uni.createFrom().nothing());
		Thread.sleep(450);
		failure(ENDPOINT, Uni.createFrom().nothing());
		assertEquals(2, attempts.get());
		Thread.sleep(450);
		failure(ENDPOINT, Uni.createFrom().nothing());
		assertEquals(2, attempts.get(), "the second pause is twice the first");
		Thread.sleep(400);
		failure(ENDPOINT, Uni.createFrom().nothing());
		assertEquals(3, attempts.get());
		Thread.sleep(1050);
		failure(ENDPOINT, Uni.createFrom().nothing());
		assertEquals(4, attempts.get(), "no pause is longer than the longest");
	}

	@Test
	public void notificationsThatReachTheLimitTogetherAreOneFailure() throws Exception {
		Uni.join().all(limits.withRetries(ENDPOINT, attempt(Uni.createFrom().nothing())),
				limits.withRetries(ENDPOINT, attempt(Uni.createFrom().nothing())),
				limits.withRetries(ENDPOINT, attempt(Uni.createFrom().nothing()))).andCollectFailures().onFailure()
				.recoverWithNull().await().atMost(WAIT);
		assertEquals(3, attempts.get());
		Thread.sleep(450);
		assertEquals("ok", limits.withRetries(ENDPOINT, attempt(Uni.createFrom().item("ok"))).await().atMost(WAIT));
	}

	@Test
	public void otherEndpointsAreNotPaused() {
		failure(ENDPOINT, Uni.createFrom().nothing());
		for (String other : new String[] { "http://endpoint.example:8081/notify", "http://other.example:8080/notify",
				"https://endpoint.example:8080/notify" }) {
			assertEquals("ok", limits.withRetries(URI.create(other), attempt(Uni.createFrom().item("ok"))).await().atMost(WAIT));
		}
	}

	@Test
	public void theMoreEndpointsReachTheirLimitTheLongerEachPauses() throws Exception {
		for (int i = 0; i < 4; i++) {
			failure(URI.create("http://endpoint" + i + ".example/notify"), Uni.createFrom().nothing());
		}
		// a fifth one pauses for twice the limits of the four others, 1600 ms, not for its own first pause of 400 ms
		failure(ENDPOINT, Uni.createFrom().nothing());
		attempts.set(0);
		Thread.sleep(1200);
		failure(ENDPOINT, Uni.createFrom().item("not asked"));
		assertEquals(0, attempts.get());
		Thread.sleep(500);
		assertEquals("ok", limits.withRetries(ENDPOINT, attempt(Uni.createFrom().item("ok"))).await().atMost(WAIT));
	}

	@Test
	public void withoutALongestPauseNoEndpointIsPaused() {
		NotificationLimits noPause = new NotificationLimits(Duration.ofMillis(100), Duration.ofSeconds(10),
				Duration.ZERO);
		for (int i = 0; i < 2; i++) {
			assertThrows(TimeoutException.class,
					() -> noPause.withRetries(ENDPOINT, attempt(Uni.createFrom().nothing())).await().atMost(WAIT));
		}
		assertEquals(2, attempts.get());
	}

}
