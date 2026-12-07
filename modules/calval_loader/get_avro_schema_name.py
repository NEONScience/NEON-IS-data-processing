#!/usr/bin/env python3
from contextlib import closing
from typing import List
import logging

SCHEMA_ALIASES = {
    'exo': 'exo2',
    'exoconductivity': 'exo2conductivity',
    'exoturbidity': 'exo2turbidity',
    'exofdom': 'exo2fdom',
    'exophorp': 'exo2phorp',
    'exodissolvedoxygen': 'exo2dissolvedoxygen',
    'exoalgae': 'exo2algae',
}


def normalize_avro_schema_name(schema_name: str) -> str:
    return SCHEMA_ALIASES.get(schema_name, schema_name)


def get_avro_schema_names(connection, asset_uid: int) -> List[str]:

    sql = '''
         select 
            distinct(ist.avro_schema_name )
         from 
            is_sensor_type ist, is_asset_definition iad2, is_asset_assignment iaa2
        where 
            iad2.asset_definition_uuid = iaa2.asset_definition_uuid 
        and 
            ist.sensor_type_name = iad2.sensor_type_name 
        and 
            iaa2.asset_uid = %(asset_uid)s
        and
            ist.avro_schema_name is not null
    '''
    with closing(connection.cursor()) as cursor:
        #print('avro schema sql is', sql)
        cursor.execute(sql, dict(asset_uid=asset_uid))
        rows = cursor.fetchall()
        if not rows:
            logging.error(f'Avro schema name not found for asset id ID {asset_uid} .')
            return []
        avro_schema_names = [row[0] for row in rows]
        print(f'asset_uid: {asset_uid}, avro_schema_names: {avro_schema_names}')
    return avro_schema_names
