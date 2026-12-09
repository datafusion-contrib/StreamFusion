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

package tech.streamfusion.arrow.writers;

import org.apache.arrow.vector.complex.ListVector;
import org.apache.flink.annotation.Internal;
import org.apache.flink.table.data.ArrayData;
import org.apache.flink.table.data.GenericArrayData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.binary.BinaryArrayData;
import org.apache.flink.table.data.binary.BinaryStringData;
import org.apache.flink.table.runtime.typeutils.ArrayDataSerializer;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.LogicalTypeFamily;
import org.apache.flink.util.Preconditions;
import tech.streamfusion.arrow.NestedRepresentation;

/** {@link ArrowFieldWriter} for Array. */
@Internal
public abstract class ArrayWriter<T> extends ArrowFieldWriter<T> {
    public static ArrayWriter<RowData> forRow(
            ListVector listVector, ArrowFieldWriter<ArrayData> elementWriter) {
        return new ArrayWriterForRow(listVector, elementWriter);
    }

    public static ArrayWriter<ArrayData> forArray(
            ListVector listVector, ArrowFieldWriter<ArrayData> elementWriter) {
        return new ArrayWriterForArray(listVector, elementWriter);
    }

    // ------------------------------------------------------------------------------------------

    private final ArrowFieldWriter<ArrayData> elementWriter;
    private ArrayDataSerializer normalizer;
    private boolean representedStrings;

    public ArrayWriter<T> preserveArrayCopySemantics(LogicalType elementType) {
        if (NestedRepresentation.contains(getValueVector().getField())) {
            normalizer = new ArrayDataSerializer(elementType);
            representedStrings = elementType.is(LogicalTypeFamily.CHARACTER_STRING);
        }
        return this;
    }

    private static boolean prepareStringArray(ArrayData array) {
        if (array.getClass() == BinaryArrayData.class) return true;
        if (array.getClass() != GenericArrayData.class) return false;
        GenericArrayData generic = (GenericArrayData) array;
        if (generic.isPrimitiveArray()) return false;
        // Copying a generic Flink array materializes each StringData's binary section.
        // Do that in the same order. The Arrow writers own their output bytes and cache units,
        // so copying the materialized wrappers and arrays first adds no isolation.
        for (Object value : generic.toObjectArray()) {
            if (value == null) continue;
            if (!(value instanceof BinaryStringData)) return false;
            ((BinaryStringData) value).ensureMaterialized();
        }
        return true;
    }

    private ArrayWriter(ListVector listVector, ArrowFieldWriter<ArrayData> elementWriter) {
        super(listVector);
        this.elementWriter = Preconditions.checkNotNull(elementWriter);
    }

    abstract boolean isNullAt(T in, int ordinal);

    abstract ArrayData readArray(T in, int ordinal);

    @Override
    public void doWrite(T in, int ordinal) {
        if (!isNullAt(in, ordinal)) {
            ((ListVector) getValueVector()).startNewValue(getCount());
            ArrayData array = readArray(in, ordinal);
            if (normalizer != null && !(representedStrings && prepareStringArray(array))) {
                array = normalizer.copy(array);
            }
            if (elementWriter instanceof IntWriter.IntWriterForArray && array.size() > 1) {
                IntWriter.IntWriterForArray integers = ((IntWriter.IntWriterForArray) elementWriter);

                integers.writeArray(array);
            } else if (elementWriter instanceof BigIntWriter.BigIntWriterForArray && array.size() > 1) {
                ((BigIntWriter.BigIntWriterForArray) elementWriter).writeArray(array);
            } else {
                for (int i = 0; i < array.size(); i++) {
                    elementWriter.write(array, i);
                }
            }
            ((ListVector) getValueVector()).endValue(getCount(), array.size());
        }
    }

    @Override
    public void finish() {
        super.finish();
        elementWriter.finish();
    }

    @Override
    public void reset() {
        super.reset();
        elementWriter.reset();
    }

    // ------------------------------------------------------------------------------------------

    /** {@link ArrayWriter} for {@link RowData} input. */
    public static final class ArrayWriterForRow extends ArrayWriter<RowData> {
        private ArrayWriterForRow(
                ListVector listVector, ArrowFieldWriter<ArrayData> elementWriter) {
            super(listVector, elementWriter);
        }

        @Override
        boolean isNullAt(RowData in, int ordinal) {
            return in.isNullAt(ordinal);
        }

        @Override
        ArrayData readArray(RowData in, int ordinal) {
            return in.getArray(ordinal);
        }
    }

    /** {@link ArrayWriter} for {@link ArrayData} input. */
    public static final class ArrayWriterForArray extends ArrayWriter<ArrayData> {
        private ArrayWriterForArray(
                ListVector listVector, ArrowFieldWriter<ArrayData> elementWriter) {
            super(listVector, elementWriter);
        }

        @Override
        boolean isNullAt(ArrayData in, int ordinal) {
            return in.isNullAt(ordinal);
        }

        @Override
        ArrayData readArray(ArrayData in, int ordinal) {
            return in.getArray(ordinal);
        }
    }
}
