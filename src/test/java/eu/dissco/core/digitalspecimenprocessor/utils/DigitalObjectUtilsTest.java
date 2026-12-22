package eu.dissco.core.digitalspecimenprocessor.utils;

import static eu.dissco.core.digitalspecimenprocessor.utils.TestUtils.DOI_PREFIX;
import static eu.dissco.core.digitalspecimenprocessor.utils.TestUtils.UPDATED;
import static eu.dissco.core.digitalspecimenprocessor.utils.TestUtils.givenEntityRelationship;
import static org.assertj.core.api.Assertions.assertThat;

import eu.dissco.core.digitalspecimenprocessor.schema.EntityRelationship;
import eu.dissco.core.digitalspecimenprocessor.util.DigitalObjectUtils;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class DigitalObjectUtilsTest {

	@Test
	void testFlattenToDigitalSpecimen() {
		// Given
		var digitalSpecimenRecord = TestUtils.givenDigitalSpecimenRecord();

		// When
		var digitalSpecimen = DigitalObjectUtils.flattenToDigitalSpecimen(digitalSpecimenRecord);

		// Then
		assertThat(digitalSpecimen.getId()).isEqualTo(DOI_PREFIX + digitalSpecimenRecord.id());
		assertThat(digitalSpecimen.getDctermsIdentifier()).isEqualTo(DOI_PREFIX + digitalSpecimenRecord.id());
		assertThat(digitalSpecimen.getOdsVersion()).isEqualTo(digitalSpecimenRecord.version());
		assertThat(digitalSpecimen.getOdsMidsLevel()).isEqualTo(digitalSpecimenRecord.midsLevel());
		assertThat(digitalSpecimen.getDctermsCreated()).isEqualTo(digitalSpecimenRecord.created());
	}

	@ParameterizedTest
	@MethodSource("provideRelationships")
	void testOldestRelationship(EntityRelationship er1, EntityRelationship er2, EntityRelationship expected) {
		// Given

		// When
		var result = DigitalObjectUtils.oldestRelationship(er1, er2);

		// Then
		assertThat(result).isEqualTo(expected);
	}

	private static Stream<Arguments> provideRelationships() {
		var older = givenEntityRelationship();
		var newer = givenEntityRelationship().withDwcRelationshipEstablishedDate(UPDATED);
		var sameAsOlder = givenEntityRelationship();
		var noDate = givenEntityRelationship().withDwcRelationshipEstablishedDate(null);
		return Stream.of(Arguments.of(newer, older, older), Arguments.of(older, newer, older),
				Arguments.of(older, sameAsOlder, older), Arguments.of(noDate, newer, newer),
				Arguments.of(newer, noDate, newer));
	}

}
