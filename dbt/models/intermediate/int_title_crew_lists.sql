-- One scan and one people join for both roles. A list is null when the title has no credit in that
-- role, and empty when none of its people have a name.
select
    crew.tconst,
    case
        when bool_or(crew.crew_role = 'director')
            then
                coalesce(
                    list(people.primary_name order by people.primary_name)
                    filter (
                        where crew.crew_role = 'director' and people.primary_name is not null
                    ),
                    []
                )
    end as directors,
    case
        when bool_or(crew.crew_role = 'writer')
            then
                coalesce(
                    list(people.primary_name order by people.primary_name)
                    filter (
                        where crew.crew_role = 'writer' and people.primary_name is not null
                    ),
                    []
                )
    end as writers
from {{ ref('bridge_title_crew') }} as crew
left join {{ ref('dim_people') }} as people using (nconst)
group by crew.tconst
