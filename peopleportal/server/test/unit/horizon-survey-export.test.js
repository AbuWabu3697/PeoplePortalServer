const assert = require("node:assert/strict");
const { test } = require("node:test");
const { HorizonSurveyController } = require("../../dist/controllers/HorizonSurveyController");
const { RegisterRoutes } = require("../../dist/routes");
const { SurveyRound } = require("../../dist/models/SurveyRound");
const { SurveyResponse } = require("../../dist/models/SurveyResponse");

test("survey export requires the Horizon service credential", async () => {
    const routes = new Map();
    RegisterRoutes(new Proxy({}, { get: (_, method) => (path, ...handlers) => {
        if (method === "get") routes.set(path, handlers);
    } }));
    const [guard] = routes.get("/api/horizon/survey-responses");
    const previous = process.env.HORIZON_PEOPLEPORTAL_TOKEN;
    const status = async authorization => {
        let failure;
        await guard({ get: () => authorization, session: {} }, {}, error => { failure = error; });
        return failure?.status;
    };
    try {
        delete process.env.HORIZON_PEOPLEPORTAL_TOKEN;
        assert.equal(await status("Bearer test-token"), 401);
        process.env.HORIZON_PEOPLEPORTAL_TOKEN = "test-token";
        assert.equal(await status(undefined), 401);
        assert.equal(await status("Bearer wrong"), 401);
        assert.equal(await status("Bearer test-token"), undefined);
    } finally {
        if (previous === undefined) delete process.env.HORIZON_PEOPLEPORTAL_TOKEN;
        else process.env.HORIZON_PEOPLEPORTAL_TOKEN = previous;
    }
});

test("survey export scopes the season and preserves N/A answer rows", async t => {
    t.mock.method(SurveyRound, "find", filter => {
        assert.deepEqual(filter, { seasonType: "FALL", seasonYear: 2026 });
        return { select: () => ({ sort: () => ({ lean: async () => [{
            roundId: "r", month: "2026-11", surveyVersion: "test-version",
        }] }) }) };
    });
    t.mock.method(SurveyResponse, "find", filter => {
        assert.deepEqual(filter, { roundId: { $in: ["r"] } });
        return { select: () => ({ sort: () => ({ lean: async () => [{
            _id: "a", roundId: "r", respondentPk: "10",
            answers: [{ questionKey: "design", value: 3 }, { questionKey: "guidance", value: null }],
        }] }) }) };
    });

    const exported = await new HorizonSurveyController().getSurveyResponses("FALL", 2026);
    assert.equal(exported.surveyVersion, "test-version");
    assert.deepEqual(exported.responses.map(row => [row.responseId, row.questionKey, row.value]), [
        ["a", "design", 3], ["a", "guidance", null],
    ]);
    assert.equal(exported.responses[0].respondentPk, "10");
});
