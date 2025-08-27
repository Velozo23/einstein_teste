CREATE DATABASE "PNAD_COVID"
    WITH
    OWNER = postgres
    ENCODING = 'UTF8'
    LOCALE_PROVIDER = 'libc'
    CONNECTION LIMIT = -1
    IS_TEMPLATE = False;



CREATE TABLE Dim_Tempo (
    ID_Tempo VARCHAR PRIMARY KEY,
    Ano INT,
    Mes INT
);

CREATE TABLE Dim_UF (
    ID_UF VARCHAR PRIMARY KEY,
    capital VARCHAR,
    Regiao VARCHAR
);


CREATE TABLE Dim_Domicilio (
    ID_Domicilio VARCHAR PRIMARY KEY,
    Tipo_domicilio VARCHAR,
    Numero_moradores INT
);

CREATE TABLE Dim_Pessoa (
    ID_Pessoa VARCHAR PRIMARY KEY,
    Sexo VARCHAR,
    Idade INT,
    Cor VARCHAR,
    Escolaridade VARCHAR,
    ocupação VARCHAR
);


CREATE TABLE Fato_Saude (
    ID_Fato SERIAL PRIMARY KEY,
    ID_Pessoa VARCHAR REFERENCES Dim_Pessoa(ID_Pessoa),
    ID_UF VARCHAR REFERENCES Dim_UF(ID_UF),
    ID_Tempo VARCHAR REFERENCES Dim_Tempo(ID_Tempo),
    ID_Domicilio VARCHAR REFERENCES Dim_Domicilio(ID_Domicilio),
    Teste_COVID VARCHAR,
    dificuldade_respirar VARCHAR,
    fadiga VARCHAR,
    passou_no_medico VARCHAR,
    pronto_socorro VARCHAR,
    febre VARCHAR,
    dor_no_peito VARCHAR,
    resultado VARCHAR
);