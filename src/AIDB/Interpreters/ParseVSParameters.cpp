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
#include <AIDB/Interpreters/ParseVSParameters.h>
#include <Core/Field.h>
#include <SearchIndex/VectorSearch.h>
#include <Poco/String.h>

namespace DB
{

namespace ErrorCodes
{
extern const int BAD_ARGUMENTS;
}

/// Parse a single "key=value" format parameter string
/// @param param The parameter string in "key=value" format
/// @return A pair of (key, value)
static inline std::pair<String, String> parseKeyValueParameter(const String & param)
{
    size_t eq_pos = param.find('=');
    if (eq_pos == String::npos)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Parameter '{}' must be in format 'key=value'", param);

    // Check if there are multiple '=' signs
    if (param.find('=', eq_pos + 1) != String::npos)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Parameter '{}' contains multiple '=' signs", param);

    String key = Poco::trim(param.substr(0, eq_pos));
    String value = Poco::trim(param.substr(eq_pos + 1));

    // Check if key or value is empty after trimming
    if (key.empty() || value.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Parameter key or value cannot be empty in '{}'", param);

    // Check if key or value contains internal spaces (not allowed)
    if (key.find(' ') != String::npos || value.find(' ') != String::npos)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Parameter key or value cannot contain spaces in '{}'", param);

    return {key, value};
}

/// Validate a single parameter value against its specification
static inline void
validateParameterValue(const String & index_type, const String & param_key, const String & param_value, const Search::ParameterSpec & spec)
{
    switch (spec.type)
    {
        case Search::ParameterSpec::ParameterType::INT: {
            int int_value;
            size_t idx;
            try
            {
                int_value = std::stoi(param_value, &idx);
            }
            catch (const std::exception &)
            {
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "{} expects an integer value for parameter: `{}`, but got `{}`",
                    index_type,
                    param_key,
                    param_value);
            }

            // Check if entire string was consumed
            if (idx < param_value.size())
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "{} expects an integer value for parameter: `{}`, but got `{}`",
                    index_type,
                    param_key,
                    param_value);

            // Validate range
            if (spec.range.has_value())
            {
                auto [min_val, max_val] = spec.range.value();
                if (int_value < min_val || int_value > max_val)
                    throw Exception(
                        ErrorCodes::BAD_ARGUMENTS,
                        "{} parameter `{}` range needs to be {}~{}",
                        index_type,
                        param_key,
                        static_cast<int>(min_val),
                        static_cast<int>(max_val));
            }
            break;
        }

        case Search::ParameterSpec::ParameterType::FLOAT: {
            float float_value;
            size_t idx;
            try
            {
                float_value = std::stof(param_value, &idx);
            }
            catch (const std::exception &)
            {
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Parameter `{}` expects a float value, got '{}'", param_key, param_value);
            }

            // Check if entire string was consumed
            if (idx < param_value.size())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Parameter `{}` expects a float value, got '{}'", param_key, param_value);

            // Validate range
            if (spec.range.has_value())
            {
                auto [min_val, max_val] = spec.range.value();
                if (float_value < min_val || float_value > max_val)
                    throw Exception(
                        ErrorCodes::BAD_ARGUMENTS, "{} parameter `{}` range needs to be {}~{}", index_type, param_key, min_val, max_val);
            }
            break;
        }

        case Search::ParameterSpec::ParameterType::STRING: {
            if (!spec.candidates.empty())
            {
                String value_to_check = spec.case_sensitive ? param_value : Poco::toUpper(param_value);

                bool found = false;
                for (const auto & candidate : spec.candidates)
                {
                    String candidate_to_check = spec.case_sensitive ? candidate : Poco::toUpper(candidate);
                    if (value_to_check == candidate_to_check)
                    {
                        found = true;
                        break;
                    }
                }

                if (!found)
                    throw Exception(
                        ErrorCodes::BAD_ARGUMENTS,
                        "{} parameter `{}` should be one of [{}].",
                        index_type,
                        param_key,
                        fmt::join(spec.candidates, ", "));
            }
            break;
        }
    }
}

namespace
{
/// Parameter category enumeration
enum class ParameterCategory
{
    BUILD, // Build parameters
    SEARCH // Search parameters
};

/// Generic parameter parser template - works with any container that supports iteration over Field objects
template <typename ParameterContainer>
AIDB::VIParameter parseParametersFromContainer(const ParameterContainer & parameters, const char * error_context)
{
    AIDB::VIParameter result;

    for (const auto & param : parameters)
    {
        if (param.getType() != Field::Types::String)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "All parameters to {} must be String", error_context);

        String param_str = param.template safeGet<String>();
        auto [key, value] = parseKeyValueParameter(param_str);
        result[key] = value;
    }

    return result;
}

/// Internal helper function: validate parameters against specifications
void validateParameters(const AIDB::VIParameter & params, const String & index_type, ParameterCategory category, bool check_parameter)
{
    // Early return if validation is not required
    if (!check_parameter || (category == ParameterCategory::SEARCH && index_type.empty()))
        return;

    String upper_index_type = Poco::toUpper(index_type);

    // Check if index type is valid
    auto it = Search::MYSCALE_VALID_INDEX_PARAMETERS_MAP.find(upper_index_type);
    if (it == Search::MYSCALE_VALID_INDEX_PARAMETERS_MAP.end())
    {
        if (category == ParameterCategory::SEARCH)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Vector search is not supported by index type `{}`", upper_index_type);
        else
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid vector index type: `{}`", upper_index_type);
    }

    // Get appropriate parameters map based on category
    const auto & valid_params = (category == ParameterCategory::BUILD) ? it->second.build_params : it->second.search_params;

    String param_type_name = (category == ParameterCategory::BUILD) ? "build" : "search";

    // Validate each parameter
    for (const auto & [param_key, param_value] : params)
    {
        auto param_it = valid_params.find(param_key);
        if (param_it == valid_params.end())
        {
            std::vector<String> valid_param_names;
            for (const auto & [name, _] : valid_params)
                valid_param_names.push_back(name);

            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "{} doesn't support index parameter: `{}`, valid parameters is [{}]",
                upper_index_type,
                param_key,
                fmt::join(valid_param_names, ", "));
        }

        validateParameterValue(upper_index_type, param_key, param_value, param_it->second);
    }
}
}

AIDB::VIParameter parseVectorSearchParameters(const Array & parameters, const String & index_type, bool check_parameter)
{
    if (parameters.empty())
        return {};

    auto result = parseParametersFromContainer(parameters, "vector scan");
    validateParameters(result, index_type, ParameterCategory::SEARCH, check_parameter);
    return result;
}

AIDB::VIParameter parseVectorIndexBuildParameters(
    const FieldVector & parameters, const String & index_type, Search::DataType vector_search_type, int dim, bool check_parameter)
{
    if (parameters.empty())
        return {};

    auto result = parseParametersFromContainer(parameters, "vector index");
    validateParameters(result, index_type, ParameterCategory::BUILD, check_parameter);

    // Checking IVFPQ
    if (Search::getVectorIndexType(index_type, vector_search_type) == Search::IndexType::IVFPQ)
    {
        auto m_it = result.find("M");
        if (m_it != result.end())
        {
            int m_value = 0;
            try
            {
                m_value = std::stoi(m_it->second);
            }
            catch (const std::exception &)
            {
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "{} expects an integer value for parameter: `M`, but got `{}`",
                    Poco::toUpper(index_type),
                    m_it->second);
            }
            if (m_value == 0 || dim == 0 || dim % m_value != 0)
            {
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "{} needs `dim`%`M`==0, `dim`!=0, `M`!=0", Poco::toUpper(index_type));
            }
            if (m_value > dim || m_value < 1)
            {
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "{} needs `M`>=`1` and `M`<=`dim`", Poco::toUpper(index_type));
            }
        }
    }

    return result;
}

}
