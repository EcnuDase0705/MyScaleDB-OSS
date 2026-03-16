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

#include <Storages/IStorage.h>

#include <Core/Defines.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/IDataType.h>
#include <Interpreters/ExpressionAnalyzer.h>
#include <Interpreters/TreeRewriter.h>

#include <Parsers/ASTFunction.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/formatAST.h>
#include <Parsers/ParserCreateQuery.h>
#include <Parsers/parseQuery.h>
#include <Storages/extractKeyExpressionList.h>
#include <Common/quoteString.h>

#include <AIDB/Common/VICommon.h>
#include <AIDB/Parsers/ASTVIDeclaration.h>
#include <AIDB/Storages/VIDescriptions.h>
#include <AIDB/Interpreters/ParseVSParameters.h>

namespace Search
{
enum class DataType;
std::string getDefaultIndexType(const DataType & search_type);
}
namespace DB
{
namespace ErrorCodes
{
    extern const int INCORRECT_QUERY;
    extern const int INVALID_VECTOR_INDEX;
    extern const int BAD_ARGUMENTS;
};

VIDescription::VIDescription(const VIDescription & other)
    : definition_ast(other.definition_ast ? other.definition_ast->clone() : nullptr)
    , expression_list_ast(other.expression_list_ast ? other.expression_list_ast->clone() : nullptr)
    , name(other.name)
    , type(other.type)
    , arguments(other.arguments)
    , index_parameters(other.index_parameters)
    , column(other.column)
    , data_type(other.data_type)
    , sample_block(other.sample_block)
    , vector_search_type(other.vector_search_type)
    //, granularity(other.granularity)
{
    if (other.expression)
        expression = other.expression->clone();
}


VIDescription & VIDescription::operator=(const VIDescription & other)
{
    if (&other == this)
        return *this;

    if (other.definition_ast)
        definition_ast = other.definition_ast->clone();
    else
        definition_ast.reset();

    name = other.name;
    type = other.type;

    arguments = other.arguments;
    column = other.column;
    data_type = other.data_type;
    sample_block = other.sample_block;
    index_parameters = other.index_parameters;
    dim = other.dim;
    vector_search_type = other.vector_search_type;
    return *this;
}

bool VIDescription::operator==(const VIDescription & other) const
{
    /// Compare the definition_ast string. In replicated cases, the new metadata is newly construted from log entry,
    /// hence the data_type, parameters, and definition_ast are different.
    /// TODO: May optimize when parameters can be compared.
    String ast_string = serializeAST(*definition_ast);
    String other_ast_string = serializeAST(*(other.definition_ast));
    return ast_string == other_ast_string;
}

VIDescription VIDescription::getVectorIndexFromAST(const ASTPtr & definition_ast, const ColumnsDescription & columns)
{
    return VIDescription::getVectorIndexFromAST(definition_ast, columns, {}, false);
}

VIDescription VIDescription::getVectorIndexFromAST(
    const ASTPtr & definition_ast, const ColumnsDescription & columns, const ConstraintsDescription & constraints, bool check_parameter)
{
    const auto * vec_index_definition = definition_ast->as<ASTVIDeclaration>();
    if (!vec_index_definition)
        throw Exception(ErrorCodes::INVALID_VECTOR_INDEX, "Cannot create vector index from non ASTVIDeclaration AST");

    if (vec_index_definition->name.empty())
        throw Exception(ErrorCodes::INCORRECT_QUERY, "Vector index must have name in definition.");

    if (vec_index_definition->column.empty())
        throw Exception(ErrorCodes::INCORRECT_QUERY, "Vector index must have column name in definition.");

    auto vec_index_type = vec_index_definition->getType();
    if (!vec_index_type)
        throw Exception(ErrorCodes::INCORRECT_QUERY, "TYPE is required for index");

    if (vec_index_type->parameters && !vec_index_type->parameters->children.empty())
        throw Exception(ErrorCodes::INCORRECT_QUERY, "Index type cannot have parameters");

    VIDescription result;
    result.definition_ast = vec_index_definition->clone();
    result.name = vec_index_definition->name;
    result.column = vec_index_definition->column;
    result.data_type = columns.get(result.column).type;
    result.vector_search_type = getSearchIndexDataType(result.data_type);
    result.type = Poco::toUpper(vec_index_type->name) == "DEFAULT" ? Search::getDefaultIndexType(result.vector_search_type)
                                                                               : vec_index_type->name;

    /// check the validity of vector column type
    Search::getVectorIndexType(result.type, result.vector_search_type);

    if (result.vector_search_type == Search::DataType::FloatVector && !constraints.empty())
    {
        result.dim = static_cast<int>(constraints.getArrayLengthByColumnName(result.column).first);
    }
    else if (result.vector_search_type == Search::DataType::BinaryVector)
    {
        const DataTypeFixedString *fixed_string_type = typeid_cast<const DataTypeFixedString *>(result.data_type.get());
        if (fixed_string_type)
            result.dim = static_cast<int>(fixed_string_type->getN() * 8);
    }

    /// parse arguments to vector index parameters
    const auto & definition_arguments = vec_index_type->arguments;
    if (definition_arguments)
    {
        for (size_t i = 0; i < definition_arguments->children.size(); ++i)
        {
            const auto * argument = definition_arguments->children[i]->as<ASTLiteral>();
            if (!argument)
                throw Exception(ErrorCodes::INCORRECT_QUERY, "Only literals can be search index arguments");
            if (argument->value.getType() != Field::Types::String)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "All parameters to vector index must be String");
            result.arguments.emplace_back(argument->value);
        }
    }

    result.index_parameters
        = parseVectorIndexBuildParameters(result.arguments, result.type, result.vector_search_type, result.dim, check_parameter);

    return result;
}

void VIDescription::recalculateWithNewColumns(const ColumnsDescription & new_columns)
{
    *this = getVectorIndexFromAST(definition_ast, new_columns);
}

bool VIDescriptions::has(const String & name) const
{
    for (const auto & index : *this)
        if (index.name == name)
            return true;
    return false;
}

bool VIDescriptions::has(const VIDescription & vec_index_desc) const
{
    for (const auto & index : *this)
        if (index == vec_index_desc)
            return true;
    return false;
}

String VIDescriptions::toString() const
{
    if (empty())
        return {};

    ASTExpressionList list;
    for (const auto & index : *this)
        list.children.push_back(index.definition_ast);

    return serializeAST(list);
}


VIDescriptions VIDescriptions::parse(const String & str, const ColumnsDescription & columns)
{
    VIDescriptions result;
    if (str.empty())
        return result;

    ParserVectorIndexDeclarationList parser;
    ASTPtr list = parseQuery(parser, str, 0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);

    for (const auto & index : list->children)
        result.emplace_back(VIDescription::getVectorIndexFromAST(index, columns));

    return result;
}


ExpressionActionsPtr VIDescriptions::getSingleExpressionForVectorIndices(const ColumnsDescription & columns, ContextPtr context) const
{
    ASTPtr combined_expr_list = std::make_shared<ASTExpressionList>();
    for (const auto & index : *this)
        for (const auto & index_expr : index.expression_list_ast->children)
            combined_expr_list->children.push_back(index_expr->clone());

    auto syntax_result = TreeRewriter(context).analyze(combined_expr_list, columns.getAllPhysical());
    return ExpressionAnalyzer(combined_expr_list, syntax_result, context).getActions(false);
}

}
