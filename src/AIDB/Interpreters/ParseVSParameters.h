/*
 * Copyright (2024) ORIGINHUB SINGAPORE PTE. LTD. and/or its affiliates
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include <AIDB/Common/VICommon.h>

namespace DB
{

// Parse and validate search parameters for vector scan
AIDB::VIParameter parseVectorSearchParameters(const Array & parameters, const String & index_type, bool check_parameter);

// Parse and validate build parameters for vector index
AIDB::VIParameter parseVectorIndexBuildParameters(const FieldVector & parameters, const String & index_type, Search::DataType vector_search_type, int dim, bool check_parameter);

}
