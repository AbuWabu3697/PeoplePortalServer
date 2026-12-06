import { Controller, Get, Query, Route, Security, SuccessResponse, Tags } from "tsoa";
import { SURVEY_VERSION } from "../config/surveyQuestions";
import { SurveyRole } from "../models/MonthlySurveyAssignment";
import { ISurveyRound, SurveyRound } from "../models/SurveyRound";
import { ISurveyAnswer, SurveyResponse } from "../models/SurveyResponse";
import { CustomValidationError, ResourceAccessError } from "../utils/errors";

type ExportRound = Pick<ISurveyRound, "roundId" | "month" | "opensAt" | "closesAt" | "status">;
interface ExportAnswer extends ISurveyAnswer {
    responseId: string;
    roundId: string;
    projectPk: string;
    respondentPk: string;
    respondentRole: SurveyRole;
    rateePk: string;
    rateeRole: SurveyRole;
    submittedAt: Date;
}

interface SurveyExport {
    surveyVersion: string;
    rounds: ExportRound[];
    responses: ExportAnswer[];
}

@Route("/api/horizon")
@Tags("Horizon")
export class HorizonSurveyController extends Controller {
    @Get("survey-responses")
    @Security("horizon")
    @SuccessResponse("200", "Survey responses exported")
    public async getSurveyResponses(
        @Query() seasonType: "FALL" | "SPRING",
        @Query() seasonYear: number,
    ): Promise<SurveyExport> {
        if (!Number.isInteger(seasonYear) || seasonYear < 1000 || seasonYear > 9999) {
            throw new CustomValidationError(400, "Use a four-digit season year");
        }

        this.setHeader("Cache-Control", "no-store");
        const rounds = await SurveyRound.find({ seasonType, seasonYear })
            .select({ _id: 0, roundId: 1, month: 1, opensAt: 1, closesAt: 1, status: 1, surveyVersion: 1 })
            .sort({ month: 1 }).lean();
        const surveyVersion = rounds[0]?.surveyVersion ?? SURVEY_VERSION;
        if (rounds.some(round => round.surveyVersion !== surveyVersion)) {
            throw new ResourceAccessError(409, "Survey rounds use multiple question versions");
        }
        const exportRounds = rounds.map(({ roundId, month, opensAt, closesAt, status }) => ({
            roundId, month, opensAt, closesAt, status,
        }));
        if (!rounds.length) return { surveyVersion, rounds: [], responses: [] };

        const responses = await SurveyResponse.find({ roundId: { $in: rounds.map(round => round.roundId) } })
            .select({ roundId: 1, projectPk: 1, respondentPk: 1, respondentRole: 1,
                rateePk: 1, rateeRole: 1, answers: 1, submittedAt: 1 })
            .sort({ roundId: 1, _id: 1 }).lean();

        return {
            surveyVersion,
            rounds: exportRounds,
            responses: responses.flatMap(({ _id, answers, ...response }) =>
                answers.map(({ questionKey, value }) => ({
                    ...response, responseId: String(_id), questionKey, value,
                })),
            ),
        };
    }
}
