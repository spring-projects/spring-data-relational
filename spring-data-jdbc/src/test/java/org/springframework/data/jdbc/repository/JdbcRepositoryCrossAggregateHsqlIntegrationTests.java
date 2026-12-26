/*
 * Copyright 2017-present the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.springframework.data.jdbc.repository;

import static java.util.Arrays.*;
import static org.assertj.core.api.Assertions.*;

import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.ComponentScan;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.FilterType;
import org.springframework.context.annotation.Import;
import org.springframework.core.convert.converter.Converter;
import org.springframework.data.annotation.Id;
import org.springframework.data.convert.ReadingConverter;
import org.springframework.data.convert.WritingConverter;
import org.springframework.data.jdbc.core.JdbcAggregateOperations;
import org.springframework.data.jdbc.core.convert.JdbcCustomConversions;
import org.springframework.data.jdbc.core.mapping.AggregateReference;
import org.springframework.data.jdbc.repository.config.EnableJdbcRepositories;
import org.springframework.data.jdbc.testing.DatabaseType;
import org.springframework.data.jdbc.testing.EnabledOnDatabase;
import org.springframework.data.jdbc.testing.IntegrationTest;
import org.springframework.data.jdbc.testing.TestConfiguration;
import org.springframework.data.relational.core.mapping.Embedded;
import org.springframework.data.relational.core.mapping.RelationalMappingContext;
import org.springframework.data.repository.CrudRepository;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.test.jdbc.JdbcTestUtils;

/**
 * Very simple use cases for creation and usage of JdbcRepositories.
 *
 * @author Jens Schauder
 * @author Salim Achouche
 * @author 박재홍
 */
@IntegrationTest
@EnabledOnDatabase(DatabaseType.HSQL)
public class JdbcRepositoryCrossAggregateHsqlIntegrationTests {

	private static final long TWO_ID = 23L;

	@Configuration
	@Import(TestConfiguration.class)
	@EnableJdbcRepositories(considerNestedRepositories = true,
			includeFilters = @ComponentScan.Filter(value = { Ones.class, ReferencingAggregateRepository.class },
					type = FilterType.ASSIGNABLE_TYPE))
	static class Config {

		@Bean
		JdbcCustomConversions jdbcCustomConversions() {
			return new JdbcCustomConversions(asList(AggregateIdToLong.INSTANCE, NumberToAggregateId.INSTANCE));
		}
	}

	@Autowired NamedParameterJdbcTemplate template;
	@Autowired Ones ones;
	@Autowired ReferencingAggregateRepository referencingAggregates;
	@Autowired RelationalMappingContext context;
	@Autowired JdbcAggregateOperations operations;

	@SuppressWarnings("ConstantConditions")
	@Test // DATAJDBC-221
	public void savesAndRead() {

		AggregateOne one = new AggregateOne();
		one.name = "Aggregate - 1";
		one.two = AggregateReference.to(TWO_ID);

		one = ones.save(one);

		AggregateOne reloaded = ones.findById(one.id).get();
		assertThat(reloaded.two.getId()).isEqualTo(TWO_ID);
	}

	@Test // DATAJDBC-221
	public void savesAndUpdate() {

		AggregateOne one = new AggregateOne();
		one.name = "Aggregate - 1";
		one.two = AggregateReference.to(42L);
		one = ones.save(one);

		one.two = AggregateReference.to(TWO_ID);

		ones.save(one);

		assertThat( //
				JdbcTestUtils.countRowsInTableWhere( //
						template.getJdbcOperations(), //
						"aggregate_one", //
						"two = " + TWO_ID) //
		).isEqualTo(1);
	}

	@Test // GH-1828
	public void savesAndReadWithConvertableId() {

		AggregateReference<AggregateWithConvertableId, AggregateId> idReference = AggregateReference
				.to(new AggregateId(TWO_ID));
		ReferencingAggregate reference = referencingAggregates
				.save(new ReferencingAggregate(null, "Reference", idReference));

		ReferencingAggregate reloaded = referencingAggregates.findById(reference.id).get();
		assertThat(reloaded.ref()).isEqualTo(idReference);
	}

	@Test // GH-2259
	void readsReferenceToPrefixedId() {

		EmployeeId id = new EmployeeId("org", 11L);
		Employee employee = operations.insert(new Employee(id, "Alice"));
		assertThat(operations.findById(id, Employee.class)).isEqualTo(employee);

		Locker locker = operations.insert(new Locker(null, AggregateReference.to(id)));
		assertThat(operations.findById(locker.id(), Locker.class)).isEqualTo(locker);
	}

	@Test // GH-2259
	void readsPartiallyPopulatedPrefixedReference() {

		EmployeeId id = new EmployeeId(null, 12L);
		Assignment assignment = operations
				.insert(new Assignment(null, AggregateReference.to(id), AggregateReference.to(new EmployeeId("another", 13L))));
		assertThat(operations.findById(assignment.id(), Assignment.class)).isEqualTo(assignment);
	}

	@Test // GH-2259
	void honorsOnEmptyForEmbeddedReferences() {

		Assignment assignment = operations.insert(new Assignment(null, null, null));

		Assignment reloaded = operations.findById(assignment.id(), Assignment.class);

		assertThat(reloaded.assignedTo()).isNull();
		assertThat(reloaded.reviewedBy().getId()).isEqualTo(new EmployeeId(null, null));
	}

	@Test // GH-2259
	void updatesReferenceWithConvertedId() {

		ReferencingAggregate saved = referencingAggregates
				.save(new ReferencingAggregate(null, "Reference", AggregateReference.to(new AggregateId(12L))));
		ReferencingAggregate changed = new ReferencingAggregate(saved.id(), saved.name(),
				AggregateReference.to(new AggregateId(TWO_ID)));

		referencingAggregates.save(changed);

		assertThat(referencingAggregates.findById(saved.id())).contains(changed);
	}

	record EmployeeId(String organization, Long employeeNumber) {
	}

	record Employee(@Id @Embedded.Nullable(prefix = "id_") EmployeeId id, String name) {
	}

	record Worker(@Id EmployeeId id) {
	}

	record Locker(@Id Long id, AggregateReference<Employee, EmployeeId> owner) {
	}

	record Assignment(@Id Long id,
			@Embedded.Nullable(prefix = "assigned_to_") AggregateReference<Worker, EmployeeId> assignedTo,
			@Embedded.Empty(prefix = "reviewed_by_") AggregateReference<Worker, EmployeeId> reviewedBy) {
	}

	interface Ones extends CrudRepository<AggregateOne, Long> {}

	static class AggregateOne {

		@Id Long id;
		String name;
		AggregateReference<AggregateTwo, Long> two;
	}

	static class AggregateTwo {

		@Id Long id;
		String name;
	}

	interface ReferencingAggregateRepository extends CrudRepository<ReferencingAggregate, Long> {

	}

	record AggregateWithConvertableId(@Id AggregateId id, String name) {

	}

	record AggregateId(Long value) {

	}

	record ReferencingAggregate(@Id Long id, String name,
			AggregateReference<AggregateWithConvertableId, AggregateId> ref) {
	}

	@WritingConverter
	private enum AggregateIdToLong implements Converter<AggregateId, Long> {

		INSTANCE;

		@Override
		public Long convert(AggregateId source) {
			return source.value;
		}
	}

	@ReadingConverter
	private enum NumberToAggregateId implements Converter<Number, AggregateId> {

		INSTANCE;

		@Override
		public AggregateId convert(Number source) {
			return new AggregateId(source.longValue());
		}
	}

}
