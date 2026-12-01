CREATE TEMPORARY TABLE mx_v2_nullable (
    seq INT PRIMARY KEY,
    i BIGINT,
    u BIGINT UNSIGNED,
    f FLOAT,
    b BOOLEAN,
    s VARCHAR(16),
    d DATETIME(6)
);

INSERT INTO mx_v2_nullable (seq, i, u, f, b, s, d) VALUES
    (0, -7, 18446744073709551615, 1.25, 1, 'text', '2026-11-11 12:13:14.123456'),
    (1, 0, 0, 0, 0, '', '2026-11-11 12:13:14.000001'),
    (2, NULL, NULL, NULL, NULL, NULL, NULL);
