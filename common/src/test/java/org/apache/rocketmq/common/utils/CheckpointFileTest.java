/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.rocketmq.common.utils;

import java.io.File;
import java.nio.file.Files;
import java.util.Collections;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import static org.assertj.core.api.Assertions.assertThat;

public class CheckpointFileTest {
    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    private final CheckpointFile.CheckpointSerializer<String> serializer =
        new CheckpointFile.CheckpointSerializer<String>() {
            @Override
            public String toLine(String entry) {
                return entry;
            }

            @Override
            public String fromLine(String line) {
                return line;
            }
        };
    private File file;
    private CheckpointFile<String> checkpoint;

    @Before
    public void setUp() throws Exception {
        file = new File(folder.getRoot(), "checkpoint");
        checkpoint = new CheckpointFile<>(file.getPath(), serializer);
        checkpoint.write(Collections.singletonList("entry"));
    }

    @Test
    public void testEmptyPrimaryTakesPrecedenceOverBackup() throws Exception {
        checkpoint.write(Collections.emptyList());

        assertThat(new CheckpointFile<>(file.getPath(), serializer).read()).isEmpty();
        assertThat(new CheckpointFile<>(checkpoint.getBackFilePath(), serializer).read()).containsExactly("entry");
    }

    @Test
    public void testMissingPrimaryReadsBackup() throws Exception {
        checkpoint.write(Collections.emptyList());
        Files.delete(file.toPath());

        assertThat(checkpoint.read()).containsExactly("entry");
    }
}
