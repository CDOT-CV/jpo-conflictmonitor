package us.dot.its.jpo.conflictmonitor.monitor.algorithms.event_state_progression;

import lombok.extern.slf4j.Slf4j;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import us.dot.its.jpo.conflictmonitor.monitor.models.event_state_progression.PhaseStateTransition;
import us.dot.its.jpo.conflictmonitor.monitor.models.event_state_progression.PhaseStateTransitionList;

import java.util.HashSet;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;

@SpringBootTest
@ActiveProfiles("test")
@DirtiesContext
@Slf4j
public class EventStateProgressionPropertiesTest {

    @MockitoBean(name = "createKafkaTopics")
    private KafkaAdmin.NewTopics createKafkaTopics;

    @Autowired
    private EventStateProgressionParameters params;

    private final int expectedNumberOfEntries = 28;

    // Test that the 'illegalSpatTransitionList' data structure can be loaded
    // from 'application.yaml'
    @Test
    public void testIllegalSpatTransitionList() {
        assertThat(params, notNullValue());
        PhaseStateTransitionList theList = params.getIllegalSpatTransitionList();
        log.info("PhaseStateTransitionList: {}", theList);
        assertThat(theList, allOf(notNullValue(), hasSize(equalTo(expectedNumberOfEntries))));

        var set = new HashSet<PhaseStateTransition>();
        for (var state : theList) {
            assertThat(state, hasProperty("stateA", notNullValue()));
            assertThat(state, hasProperty("stateB", notNullValue()));
            set.add(state);
        }

        // Check for duplicate entries: the number in the deduplicated set should be same as the list
        assertThat("Duplicate entries", set, hasSize(equalTo(expectedNumberOfEntries)));



    }

}
