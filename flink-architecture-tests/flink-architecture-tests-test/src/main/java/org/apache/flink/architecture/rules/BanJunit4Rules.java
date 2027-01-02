/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.architecture.rules;

import com.tngtech.archunit.base.DescribedPredicate;
import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.junit.ArchTest;
import com.tngtech.archunit.lang.ArchCondition;
import com.tngtech.archunit.lang.ArchRule;
import com.tngtech.archunit.lang.ConditionEvents;
import com.tngtech.archunit.lang.SimpleConditionEvent;

import static com.tngtech.archunit.base.DescribedPredicate.not;
import static com.tngtech.archunit.core.domain.JavaClass.Predicates.resideInAnyPackage;
import static com.tngtech.archunit.lang.ConditionEvent.createMessage;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;
import static com.tngtech.archunit.library.freeze.FreezingArchRule.freeze;

/** Rules for modules already completed the migration of junit5. */
public class BanJunit4Rules {

    private static final DescribedPredicate<JavaClass> JUNIT4_CLASSES =
            resideInAnyPackage("junit..", "org.junit..")
                    .and(not(resideInAnyPackage("org.junit.jupiter..", "org.junit.platform..")))
                    .as("JUnit 4 classes");

    // Catches tests that get JUnit 4 through a base class such as TestLogger without referencing
    // JUnit 4 themselves.
    private static final ArchCondition<JavaClass> EXTEND_A_CLASS_THAT_DEPENDS_ON_JUNIT4 =
            new ArchCondition<JavaClass>("extend a class that depends on JUnit 4") {
                @Override
                public void check(JavaClass clazz, ConditionEvents events) {
                    final boolean extendsJunit4Class =
                            clazz.getAllRawSuperclasses().stream()
                                    .anyMatch(BanJunit4Rules::dependsOnJunit4);
                    final String message =
                            extendsJunit4Class
                                    ? "extends <"
                                            + clazz.getRawSuperclass().get().getName()
                                            + ">, which brings in JUnit 4"
                                    : "does not extend a class that depends on JUnit 4";
                    // noClasses() inverts the events, so a satisfied event is the one reported.
                    events.add(
                            new SimpleConditionEvent(
                                    clazz, extendsJunit4Class, createMessage(clazz, message)));
                }
            };

    @ArchTest
    public static final ArchRule NO_NEW_ADDED_JUNIT4_TEST_RULE =
            freeze(
                    noClasses()
                            .that()
                            .resideInAPackage("org.apache.flink..")
                            .should()
                            .dependOnClassesThat(JUNIT4_CLASSES)
                            .orShould(EXTEND_A_CLASS_THAT_DEPENDS_ON_JUNIT4)
                            .as("Junit4 is forbidden, please use Junit5 instead"));

    private static boolean dependsOnJunit4(JavaClass clazz) {
        return clazz.getDirectDependenciesFromSelf().stream()
                .anyMatch(dependency -> JUNIT4_CLASSES.test(dependency.getTargetClass()));
    }
}
