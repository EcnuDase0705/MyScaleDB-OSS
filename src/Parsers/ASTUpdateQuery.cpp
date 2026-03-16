#include <Parsers/ASTUpdateQuery.h>
#include <Common/quoteString.h>

namespace DB
{

String ASTUpdateQuery::getID(char delim) const
{
    return "UpdateQuery" + (delim + getDatabase()) + delim + getTable();
}

ASTPtr ASTUpdateQuery::clone() const
{
    auto res = std::make_shared<ASTUpdateQuery>(*this);
    res->children.clear();

    const auto add_children_if_needed = [&](const auto & src, auto & dst)
    {
        if (!src)
            return;

        dst = src->clone();
        res->children.push_back(dst);
    };

    add_children_if_needed(partition, res->partition);
    add_children_if_needed(predicate, res->predicate);
    add_children_if_needed(assignments, res->assignments);
    add_children_if_needed(settings_ast, res->settings_ast);

    cloneTableOptions(*res);
    return res;
}

void ASTUpdateQuery::formatQueryImpl(const FormatSettings & settings, FormatState & state, FormatStateStacked frame) const
{
    settings.ostr << "UPDATE ";

    if (database)
    {
        settings.ostr << backQuoteIfNeed(getDatabase());
        settings.ostr << ".";
    }

    settings.ostr << backQuoteIfNeed(getTable());
    formatOnCluster(settings);

    settings.ostr << " SET ";
    assignments->formatImpl(settings, state, frame);

    if (partition)
    {
        settings.ostr << " IN PARTITION ";
        partition->formatImpl(settings, state, frame);
    }

    settings.ostr << " WHERE ";
    predicate->formatImpl(settings, state, frame);
}


}

