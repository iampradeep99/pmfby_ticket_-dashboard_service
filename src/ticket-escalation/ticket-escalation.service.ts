import {
  BadRequestException,
  ConflictException,
  Injectable,
  Inject,
  NotFoundException,
} from '@nestjs/common';
import * as streamBuffers from 'stream-buffers';
import { Db, Collection } from 'mongodb';
import * as NodeCache from 'node-cache';
import axios, { AxiosResponse } from 'axios';
import { UtilService } from '../commonServices/utilService';
import * as fs from 'fs-extra';
import * as path from 'path';
import * as archiver from 'archiver';
import { RedisWrapper } from '../commonServices/redisWrapper';
const XLSX = require('xlsx');
import * as ExcelJS from 'exceljs';
import { MailService } from '../mail/mail.service';
import {
  generateSupportTicketEmailHTML,
  getCurrentFormattedDateTime,
} from '../templates/mailTemplates';
import { GCPServices } from '../commonServices/GCSFileUpload';
import { format } from '@fast-csv/format';
import { pipe } from 'rxjs';
import { Sequelize } from 'sequelize-typescript';
import { QueryTypes, Transaction } from 'sequelize';
import { MongoClient } from 'mongodb';
import * as moment from 'moment';
import { parse } from 'csv-parse/sync';
import config from '../environment/config';
import { randomBytes } from 'crypto';
import * as FormData from 'form-data';
import { gunzipSync } from 'zlib';
import * as https from 'https';
import {
  isSameAssignee,
  TicketAssignmentOutboxService,
} from './ticket-assignment-outbox.service';
import {
  AssignmentReviewRecords,
  TicketRoleMappingOutboxService,
} from './ticket-role-mapping-outbox.service';
const Logger = require('../commonServices/logger');

// import * as ExcelJS from 'exceljs';

type AssignmentRoleMapping = {
  reviewId: number;
  TicketRoleUserID: number;
  UserID: string;
  UserName: string | null;
  ToRole: string;
  RoleName: string | null;
  StateID: string | null;
  DistrictID: string | null;
  MobileNo: string | null;
};

const assignmentRoleIds = new Map<string, number>([
  ['INSURANCE_COMPANY', 0],
  ['STATE_GOVT_ADMIN', 1],
  ['STATEADMIN', 1],
  ['STATE_GOVT_USER', 2],
  ['STATEUSER', 2],
  ['DEPUTY_DIRECTOR', 3],
]);

const assignmentRestoreActor = 'Ticket unassign API';

function assignmentRoleKeySql(column: 'review.ToRole' | 'mapping.ToRole') {
  return `CASE BINARY ${column}
    WHEN 'STATEADMIN' THEN 'STATE_GOVT_ADMIN'
    WHEN 'STATEUSER' THEN 'STATE_GOVT_USER'
    ELSE ${column}
  END`;
}

@Injectable()
export class TicketEscalationService {
  private logger: InstanceType<typeof Logger>;

  private ticketCollection: Collection;
  private ticketDbCollection: Collection;
  private tokenCache = new NodeCache({ stdTTL: 30 * 60 });

  private readonly PMFBY_ROLE_URL = config.pmfbyRoleURL;
  private readonly RoleURL =
    'https://pmfby.gov.in/krishirakshak/v1/user/user/roleWiseUserList';
  //  private readonly RoleURL = "http://10.128.60.9:3011/krishirakshak/v1/user/user/roleWiseUserList"

  public gcp = new GCPServices();
  logDir = path.join(__dirname, '..', 'logs');

  constructor(
    @Inject('MONGO_DB') private readonly db: Db,
    @Inject('SEQUELIZE') private readonly sequelize: Sequelize,
    private readonly redisWrapper: RedisWrapper,
    private readonly mailService: MailService,
    private readonly utilServices: UtilService,
    private readonly assignmentOutbox: TicketAssignmentOutboxService,
    private readonly roleMappingOutbox: TicketRoleMappingOutboxService,
  ) {
    this.ticketCollection = this.db.collection('tickets');
    this.ticketDbCollection = this.db.collection(
      'SLA_KRPH_SupportTickets_Records',
    );
    this.logger = new Logger('Call_Quality_Assurance_Service.log');
  }

  async fetchRoles(
    payload: any,
  ): Promise<{ data: any; message: { msg: string; code: number } }> {
    try {
      const response: AxiosResponse<any> = await axios.get(
        this.PMFBY_ROLE_URL,
        {
          params: payload || {},
          timeout: 10000,
          headers: { 'Content-Type': 'application/json' },
        },
      );

      if (!response?.data?.data) {
        return {
          data: null,
          message: { msg: 'No data received from API', code: 0 },
        };
      }

      const allRoles = response.data.data;

      if (!payload?.type) {
        const uniqueUserTypes = Array.from(
          new Set(allRoles.map((r: any) => r.userType)),
        )
          .filter(Boolean)
          .sort()
          .map((type) => ({ userType: type }));

        return {
          data: uniqueUserTypes,
          message: { msg: 'Fetched all unique user types', code: 1 },
        };
      }

      const filteredRoles = allRoles.filter(
        (r: any) => r.userType?.toLowerCase() === payload.type.toLowerCase(),
      );

      return {
        data: filteredRoles,
        message: {
          msg: `Fetched roles for userType: ${payload.type}`,
          code: 1,
        },
      };
    } catch (error: any) {
      let errorMsg = 'Failed to fetch roles';
      if (error.response) {
        errorMsg = `API responded with status ${error.response.status}`;
      } else if (error.request) {
        errorMsg = 'No response received from API';
      } else if (error.message) {
        errorMsg = `Error: ${error.message}`;
      }

      return {
        data: null,
        message: { msg: errorMsg, code: 0 },
      };
    }
  }

  async getRole(payload: any) {
    try {
      const { StateID } = payload;
      if (!StateID)
        return { data: {}, message: { msg: 'StateID required', code: 0 } };

      const db = this.db;
      const collectionName = 'escalation_matrix_master';

      const results = await db
        .collection(collectionName)
        .aggregate([
          {
            $match: { state_id: StateID },
          },
          {
            $project: {
              _id: 0,
              Bank_id: '$bank_id',
              Bank_name: '$bank_name',
              Bank_type: '$bank_type',
              Pfms_bank_code: '$pfms_bank_code',
              Pfms_bank_name: '$pfms_bank_name',
              Bank_code: '$bank_code',
              Administering_agency: '$administering_agency',
              Ownership_type: '$ownership_type',
              Apex_bank_id: '$apex_bank_id',
              State_id: '$state_id',
              State_code: '$state_code',
            },
          },
        ])
        .toArray();

      if (!results.length) {
        return { data: {}, message: { msg: 'No data found', code: 0 } };
      }
      const obj = {
        BankInfo: results,
      };
      return {
        data: obj,
        message: { msg: 'Fetched', code: 1 },
      };
    } catch (err) {
      return { data: {}, message: { msg: 'Error', code: 0 } };
    }
  }

  async getTokenOld() {
    try {
      const payload = {
        deviceType: config.pmfbyConfig.deviceType,
        otp: Number(config.pmfbyConfig.otp),
        password: config.pmfbyConfig.password,
        mobile: config.pmfbyConfig.mobile,
      };

      const response = await axios.post(
        config.pmfbyConfig.login_api_url,
        payload,
        {
          httpsAgent: new https.Agent({ rejectUnauthorized: false }),
        },
      );

      const token = response?.data?.data?.token;
      console.log(token);

      if (!token) {
        throw new Error('Token not received from login API');
      }

      return token;
    } catch (error) {
      console.error('Error in getToken():', error);
      throw error;
    }
  }

  async getToken() {
    try {
      const payload = {
        deviceType: 'android',
        otp: 123456,
        password:
          'af0ea0b9a3da1d35cae98df93385c49c0dc5185573b005041e973ee3683d20d91ec9a089f4647ab47287753278580adf3501828c5ef9047c1f168a707fa40f8c',
        mobile: '9899499022',
      };

      const response = await axios.post(
        // "https://pmfbydemo.amnex.co.in/api/v2/external/service/login",
        'https://pmfby.gov.in/krishirakshak/v1/user/user/login',
        payload,
        {
          httpsAgent: new https.Agent({ rejectUnauthorized: false }),
        },
      );

      const token = response?.data?.data?.token;
      console.log(token);

      if (!token) {
        throw new Error('Token not received from login API');
      }

      return token;
    } catch (error) {
      console.error('Error in getToken():', error);
      throw error;
    }
  }

  /* async getRolesForGovt(payload: any) {
    try {
      let token: string;
      try {
        token = await this.getToken();
      } catch (tokenErr: any) {
        return {
          data: null,
          message: {
            msg: "Failed to generate token",
            code: 0,
            errorType: "TOKEN_ERROR",
            detail: tokenErr?.message
          },
        };
      }
  
      const EnumRole: Record<string, number> = {
        STATE_GOVT_ADMIN: 1,
        STATE_GOVT_USER: 2,
        DEPUTY_DIRECTOR: 3
      };
  
      const roleMap: Record<number, string> = {
        1: "STATE_GOVT_ADMIN",
        2: "STATE_GOVT_USER",
        3: "DEPUTY_DIRECTOR"
      };
  
      const axiosPayload = {
        roleName: roleMap[payload?.roleName],
        stateID: payload?.stateID,
      };
  
      if (!axiosPayload.roleName) {
        return {
          data: null,
          message: {
            msg: "Invalid roleName provided in payload",
            code: 0,
            errorType: "INPUT_VALIDATION_ERROR",
            detail: { received: payload?.roleName }
          },
        };
      }
  
      console.log("Calling External API With Payload:", axiosPayload);
  
      let apiResponse: any;
      try {
        apiResponse = await axios.get(this.RoleURL, {
          params: axiosPayload,
          timeout: 10000,
          headers: { token },
        });
      } catch (axiosErr: any) {
        const status = axiosErr?.response?.status;
        const apiMsg = axiosErr?.response?.data?.message || axiosErr?.message;
  
        return {
          data: null,
          message: {
            msg: "External API call failed",
            code: 0,
            errorType: "EXTERNAL_API_ERROR",
            httpStatus: status,
            detail: apiMsg,
            url: this.RoleURL,
          },
        };
      }
  
      const data = apiResponse?.data;
  
      if (!data?.data) {
        return {
          data: null,
          message: {
            msg: "No data received from external API",
            code: 0,
            errorType: "API_NO_DATA",
          },
        };
      }
  
      let updatedData: any[] = [];
      try {
        updatedData = data.data
          .map((item: any) => ({
            ...item,
            roleName: EnumRole[item.roleName] || item.roleName,
          }))
          .filter(
            (item: any, index: number, self: any[]) =>
              index === self.findIndex((t) => t.userID === item.userID)
          );
      } catch (processingErr: any) {
        return {
          data: null,
          message: {
            msg: "Error occurred while processing API data",
            code: 0,
            errorType: "DATA_PROCESSING_ERROR",
            detail: processingErr.message,
          },
        };
      }
  
      return {
        data: updatedData,
        message: { msg: "Success", code: 1 },
      };
    } catch (unexpectedErr: any) {
      return {
        data: null,
        message: {
          msg: "Unexpected internal server error",
          code: 0,
          errorType: "UNHANDLED_ERROR",
          detail: unexpectedErr?.message,
        },
      };
    }
  } */

  async getRolesForGovt(payload: any) {
    try {
      let token: string;
      try {
        token = await this.getToken();
      } catch (tokenErr: any) {
        return {
          data: null,
          message: {
            msg: 'Failed to generate token',
            code: 0,
            errorType: 'TOKEN_ERROR',
            detail: tokenErr?.message,
          },
        };
      }

      const EnumRole: Record<string, number> = {
        STATE_GOVT_ADMIN: 1,
        STATE_GOVT_USER: 2,
        DEPUTY_DIRECTOR: 3,
      };

      const roleMap: Record<number, string> = {
        1: 'STATE_GOVT_ADMIN',
        2: 'STATE_GOVT_USER',
        3: 'DEPUTY_DIRECTOR',
      };

      const axiosPayload = {
        roleName: roleMap[payload?.roleName],
        stateID: payload?.stateID,
      };

      if (!axiosPayload.roleName) {
        return {
          data: null,
          message: {
            msg: 'Invalid roleName provided in payload',
            code: 0,
            errorType: 'INPUT_VALIDATION_ERROR',
            detail: { received: payload?.roleName },
          },
        };
      }

      let apiResponse: any;
      try {
        apiResponse = await axios.get(this.RoleURL, {
          params: axiosPayload,
          timeout: 10000,
          headers: { token },
        });
      } catch (axiosErr: any) {
        console.log(axiosErr);
        return {
          data: null,
          message: {
            msg: 'External API call failed',
            code: 0,
            errorType: 'EXTERNAL_API_ERROR',
            detail: axiosErr?.message,
          },
        };
      }

      const data = apiResponse?.data;

      if (!data?.data) {
        return {
          data: null,
          message: {
            msg: 'No data received from external API',
            code: 0,
            errorType: 'API_NO_DATA',
          },
        };
      }

      let updatedData: any[] = [];
      try {
        // 🔹 Existing logic (UNCHANGED)
        updatedData = data.data
          .map((item: any) => ({
            ...item,
            roleName: EnumRole[item.roleName] || item.roleName,
          }))
          .filter(
            (item: any, index: number, self: any[]) =>
              index === self.findIndex((t) => t.userID === item.userID),
          );

        // 🔹 NEW ADDITION (StateWiseDistrict)
        if (payload?.viewMode === 'StateWiseDistrict') {
          const districtMap = new Map<string, any>();

          updatedData.forEach((item: any) => {
            if (!districtMap.has(item.districtID)) {
              districtMap.set(item.districtID, {
                districtID: item.districtID,
                districtName: item.districtName,
                stateID: item.stateID,
                stateName: item.stateName,
              });
            }
          });

          return {
            data: Array.from(districtMap.values()),
            message: { msg: 'Success', code: 1 },
          };
        }

        // 🔹 NEW: DistrictWiseUser (filter users by district)
        if (payload?.viewMode === 'DistrictWiseUser') {
          if (!payload?.districtID) {
            return {
              data: null,
              message: {
                msg: 'districtID is required for DistrictWiseUser view',
                code: 0,
                errorType: 'INPUT_VALIDATION_ERROR',
              },
            };
          }

          const districtUsers = updatedData.filter(
            (item: any) => item.districtID === payload.districtID,
          );

          return {
            data: districtUsers,
            message: { msg: 'Success', code: 1 },
          };
        }
      } catch (processingErr: any) {
        console.log(processingErr);
        return {
          data: null,
          message: {
            msg: 'Error occurred while processing API data',
            code: 0,
            errorType: 'DATA_PROCESSING_ERROR',
            detail: processingErr.message,
          },
        };
      }

      // 🔹 Default response (UNCHANGED)
      return {
        data: updatedData,
        message: { msg: 'Success', code: 1 },
      };
    } catch (unexpectedErr: any) {
      return {
        data: null,
        message: {
          msg: 'Unexpected internal server error',
          code: 0,
          errorType: 'UNHANDLED_ERROR',
          detail: unexpectedErr?.message,
        },
      };
    }
  }

  async insuracneTicketListingServicePrevious(payload: any) {
    try {
      const db = this.db;

      let {
        fromdate,
        toDate,
        ticketCategoryID,
        supportTicketTypeID,
        supportTicketNo,
        ticketHeaderID,
        stateID,
        insuranceCompanyID,
        pageIndex = 1,
        pageSize = 100,
        objCommon,
      } = payload;

      ticketHeaderID = Number(ticketHeaderID);
      ticketCategoryID = Number(ticketCategoryID);
      supportTicketTypeID = Number(supportTicketTypeID);
      insuranceCompanyID = Number(insuranceCompanyID);

      if (
        !objCommon ||
        !objCommon.insertedUserID ||
        objCommon.insertedUserID === ''
      ) {
        return {
          data: [],
          message: { msg: 'User Id is required', code: '0' },
        };
      }

      const [Delta] = await Promise.all([
        new UtilService().getSupportTicketUserDetail(objCommon.insertedUserID),
      ]);

      const responseInfo = await new UtilService().unGZip(
        Delta.responseDynamic,
      );
      const item = (responseInfo.data as any)?.user?.[0];

      console.log(responseInfo);
      if (!item) return { rcode: 0, rmessage: 'User details not found.' };

      const userDetail = {
        InsuranceCompanyID: item.InsuranceCompanyID
          ? await new UtilService().convertStringToArray(
              item.InsuranceCompanyID,
            )
          : [],
        StateMasterID: item.StateMasterID
          ? await new UtilService().convertStringToArray(item.StateMasterID)
          : [],
        BRHeadTypeID: item.BRHeadTypeID,
        LocationTypeID: item.LocationTypeID,
        FromDay: item?.FromDay,
        EscalationFlag: item?.EscalationFlag,
        AppAccessID: item?.AppAccessID,
      };

      const { InsuranceCompanyID, StateMasterID, LocationTypeID, AppAccessID } =
        userDetail;
      let locationFilter: any = {};

      if (LocationTypeID === 1 && StateMasterID?.length) {
        locationFilter = { FilterStateID: { $in: StateMasterID.map(Number) } };
      } else if (LocationTypeID === 2) {
        const districtInfo = await new UtilService().GetDetailsForDistrictUsers(
          Number(AppAccessID),
        );
        const collectedDistrictInfo = await new UtilService().unGZip(
          districtInfo.responseDynamic,
        );

        const districtId: number[] = [];
        if (
          collectedDistrictInfo?.masterdatabinding &&
          Array.isArray(collectedDistrictInfo.masterdatabinding)
        ) {
          for (const itemData of collectedDistrictInfo.masterdatabinding) {
            districtId.push(itemData.DistrictCodeAlpha);
          }
          locationFilter = { DistrictMasterID: { $in: districtId } };
        } else {
          console.warn('Invalid district info format:', collectedDistrictInfo);
          locationFilter = {};
        }
      }

      const match: any = { ...locationFilter };

      if (ticketHeaderID && ticketHeaderID !== 0)
        match.TicketHeaderID = ticketHeaderID;

      if (insuranceCompanyID && insuranceCompanyID !== 0) {
        const requestedInsuranceIDs = String(insuranceCompanyID)
          .split(',')
          .map((id) => Number(id.trim()));
        const allowedInsuranceIDs = InsuranceCompanyID.map(Number);
        const validInsuranceIDs = requestedInsuranceIDs.filter((id) =>
          allowedInsuranceIDs.includes(id),
        );
        if (validInsuranceIDs.length === 0) {
          return { rcode: 0, rmessage: 'Unauthorized InsuranceCompanyID(s).' };
        }
        match.InsuranceCompanyID = { $in: validInsuranceIDs };
      } else if (InsuranceCompanyID?.length) {
        match.InsuranceCompanyID = { $in: InsuranceCompanyID.map(Number) };
      }

      if (stateID && Number(stateID) !== 0 && LocationTypeID !== 2) {
        const requestedStateIDs = String(stateID)
          .split(',')
          .map((id) => Number(id.trim()));
        const validStateIDs = requestedStateIDs.filter((id) =>
          StateMasterID.map(Number).includes(id),
        );
        if (validStateIDs.length === 0) {
          return { rcode: 0, rmessage: 'Unauthorized StateID(s).' };
        }
        match.StateMasterID = { $in: validStateIDs };
      } else if (StateMasterID.length && LocationTypeID !== 2) {
        match.FilterStateID = { $in: StateMasterID.map(Number) };
      }

      if (fromdate && toDate) {
        match.Created = {
          $gte: new Date(`${fromdate}T00:00:00.000Z`),
          $lte: new Date(`${toDate}T23:59:59.999Z`),
        };
      }

      if (ticketCategoryID && ticketCategoryID !== 0)
        match.TicketCategoryID = ticketCategoryID;
      if (supportTicketTypeID && supportTicketTypeID !== 0)
        match.SupportTicketTypeID = supportTicketTypeID;
      if (supportTicketNo) match.SupportTicketNo = supportTicketNo;

      const pipeline: any[] = [
        {
          $match: { ...match, TicketStatusID: { $ne: 109303 } },
        },
        {
          $lookup: {
            from: 'Ticket_Assignment_History',
            localField: 'SupportTicketID',
            foreignField: 'SupportTicketID',
            as: 'assignmentHistory',
          },
        },
        {
          $match: { assignmentHistory: { $size: 0 } },
        },
        {
          $facet: {
            data: [
              { $sort: { InsertDateTime: -1 } },
              ...(pageIndex !== -1
                ? [{ $skip: (pageIndex - 1) * pageSize }, { $limit: pageSize }]
                : []),
              {
                $project: {
                  _id: 0,
                  SupportTicketNo: 1,
                  SupportTicketID: 1,
                  RequestorName: 1,
                  RequestorMobileNo: 1,
                  RequestYear: 1,
                  RequestSeason: 1,
                  ApplicationNo: 1,
                  InsurancePolicyNo: 1,
                  TicketCategoryName: 1,
                  TicketTypeName: 1,
                  TicketHeadName: 1,
                  StateMasterName: 1,
                  TicketDescription: 1,
                  Created: {
                    $dateToString: {
                      date: { $toDate: '$Created' },
                      format: '%Y-%m-%dT%H:%M:%S',
                      timezone: 'Asia/Kolkata',
                    },
                  },
                },
              },
            ],
            totalCount: [{ $count: 'count' }],
            ticketStatusSummary: [
              {
                $project: {
                  TicketStatusID: 1,
                  TicketHeaderID: 1,
                  customStatus: {
                    $switch: {
                      branches: [
                        {
                          case: { $eq: ['$TicketStatusID', 109301] },
                          then: 'Open',
                        },
                        {
                          case: { $eq: ['$TicketStatusID', 109302] },
                          then: 'In-Progress',
                        },
                        {
                          case: { $eq: ['$TicketStatusID', 109304] },
                          then: 'Re-Open',
                        },
                      ],
                      default: 'Other',
                    },
                  },
                },
              },
              { $group: { _id: '$customStatus', count: { $sum: 1 } } },
            ],
          },
        },
      ];

      console.log(JSON.stringify(pipeline));
      const aggResult = await db
        .collection('SLA_Ticket_listing')
        .aggregate(pipeline, { allowDiskUse: true })
        .toArray();
      const result = aggResult[0] || {
        data: [],
        totalCount: [],
        ticketStatusSummary: [],
      };

      if (result.data.length === 0) {
        return {
          data: [],
          message: { msg: 'Record Not Found', code: '0' },
          totalCount: 0,
          totalPages: 0,
        };
      }

      const ticketSummary = result.ticketStatusSummary.map((item) => ({
        Total: item.count.toString(),
        TicketStatus: item._id,
      }));

      return {
        obj: { status: ticketSummary, supportTicket: result.data },
        message: { msg: 'Fetched Success', code: '1' },
        totalCount: result.totalCount[0]?.count || 0,
        totalPages:
          pageSize > 0
            ? Math.ceil((result.totalCount[0]?.count || 0) / pageSize)
            : 1,
      };
    } catch (err) {
      console.error('Top-level error:', err);
      return { data: [], message: 'Unexpected error' };
    }
  }

  async insuracneTicketListingService(payload: any) {
    try {
      const db = this.db;

      let {
        fromdate,
        toDate,
        ticketCategoryID,
        supportTicketTypeID,
        supportTicketNo,
        ticketHeaderID,
        stateID,
        insuranceCompanyID,
        pageIndex = 1,
        pageSize = 100,
        objCommon,
      } = payload;

      ticketHeaderID = Number(ticketHeaderID);
      ticketCategoryID = Number(ticketCategoryID);
      supportTicketTypeID = Number(supportTicketTypeID);
      insuranceCompanyID = Number(insuranceCompanyID);

      if (
        !objCommon ||
        !objCommon.insertedUserID ||
        objCommon.insertedUserID === ''
      ) {
        return {
          data: [],
          message: { msg: 'User Id is required', code: '0' },
        };
      }

      const [Delta] = await Promise.all([
        new UtilService().getSupportTicketUserDetail(objCommon.insertedUserID),
      ]);

      const responseInfo = await new UtilService().unGZip(
        Delta.responseDynamic,
      );
      const item = (responseInfo.data as any)?.user?.[0];

      console.log(item, 'item');

      if (!item) return { data: {}, message: { msg: 'Not Found', code: '0' } };

      const userDetail = {
        InsuranceCompanyID: item.InsuranceCompanyID
          ? await new UtilService().convertStringToArray(
              item.InsuranceCompanyID,
            )
          : [],
        StateMasterID: item.StateMasterID
          ? await new UtilService().convertStringToArray(item.StateMasterID)
          : [],
        BRHeadTypeID: item.BRHeadTypeID,
        LocationTypeID: item.LocationTypeID,
        FromDay: item?.FromDay,
        EscalationFlag: item?.EscalationFlag,
        AppAccessID: item?.AppAccessID,
      };

      console.log(userDetail);
      const { InsuranceCompanyID, StateMasterID, LocationTypeID, AppAccessID } =
        userDetail;
      let locationFilter: any = {};

      if (LocationTypeID === 1 && StateMasterID?.length) {
        locationFilter = { FilterStateID: { $in: StateMasterID.map(Number) } };
      } else if (LocationTypeID === 2) {
        const districtInfo = await new UtilService().GetDetailsForDistrictUsers(
          Number(AppAccessID),
        );
        const collectedDistrictInfo = await new UtilService().unGZip(
          districtInfo.responseDynamic,
        );
        const districtId: number[] = [];
        if (
          collectedDistrictInfo?.masterdatabinding &&
          Array.isArray(collectedDistrictInfo.masterdatabinding)
        ) {
          for (const itemData of collectedDistrictInfo.masterdatabinding) {
            districtId.push(itemData.DistrictCodeAlpha);
          }
          locationFilter = { DistrictMasterID: { $in: districtId } };
        } else {
          locationFilter = {};
        }
      }

      const match: any = { ...locationFilter };

      if (ticketHeaderID && ticketHeaderID !== 0)
        match.TicketHeaderID = ticketHeaderID;

      if (insuranceCompanyID && insuranceCompanyID !== 0) {
        const requestedInsuranceIDs = String(insuranceCompanyID)
          .split(',')
          .map((id) => Number(id.trim()));
        const allowedInsuranceIDs = InsuranceCompanyID.map(Number);
        const validInsuranceIDs = requestedInsuranceIDs.filter((id) =>
          allowedInsuranceIDs.includes(id),
        );
        // if (validInsuranceIDs.length === 0) {
        //   // return { rcode: 0, rmessage: "Unauthorized InsuranceCompanyID(s)." };
        //   return { data:[] ,message:{msg:"Unauthorized InsuranceCompanyID(s).", code:"0"}};

        // }
        match.InsuranceCompanyID = { $in: validInsuranceIDs };
      } else if (InsuranceCompanyID?.length) {
        match.InsuranceCompanyID = { $in: InsuranceCompanyID.map(Number) };
      }

      if (stateID && Number(stateID) !== 0 && LocationTypeID !== 2) {
        console.log(stateID);
        const requestedStateIDs = String(stateID)
          .split(',')
          .map((id) => Number(id.trim()));
        const validStateIDs = requestedStateIDs.filter((id) =>
          StateMasterID.map(Number).includes(id),
        );
        console.log(validStateIDs);

        // if (validStateIDs.length === 0) {
        //   return { data:[] ,message:{msg:"Un-Authorised State", code:"0"}};
        // }
        match.StateMasterID = { $in: validStateIDs };
      } else if (StateMasterID.length && LocationTypeID !== 2) {
        match.FilterStateID = { $in: StateMasterID.map(Number) };
      }

      console.log(JSON.stringify(match));

      if (fromdate && toDate) {
        match.Created = {
          $gte: new Date(`${fromdate}T00:00:00.000Z`),
          $lte: new Date(`${toDate}T23:59:59.999Z`),
        };
      }

      if (ticketCategoryID && ticketCategoryID !== 0)
        match.TicketCategoryID = ticketCategoryID;
      if (supportTicketTypeID && supportTicketTypeID !== 0)
        match.SupportTicketTypeID = supportTicketTypeID;
      if (supportTicketNo) match.SupportTicketNo = supportTicketNo;

      const pipelineInfo: any[] = [
        { $match: { ...match, TicketStatusID: { $eq: 109302 } } },
        { $limit: pageSize * 2 },
        { $sort: { InsertDateTime: -1 } },
        {
          $lookup: {
            from: 'Ticket_Assignment_History',
            localField: 'SupportTicketID',
            foreignField: 'SupportTicketID',
            as: 'assignmentHistory',
          },
        },
        { $match: { assignmentHistory: { $size: 0 } } },
        {
          $facet: {
            data: [
              { $skip: (pageIndex - 1) * pageSize },
              { $limit: pageSize },
              {
                $project: {
                  _id: 0,
                  SupportTicketNo: 1,
                  SupportTicketID: 1,
                  RequestorName: 1,
                  RequestorMobileNo: 1,
                  RequestYear: 1,
                  RequestSeason: 1,
                  ApplicationNo: 1,
                  InsurancePolicyNo: 1,
                  TicketCategoryName: 1,
                  TicketTypeName: 1,
                  TicketHeadName: 1,
                  StateMasterName: 1,
                  TicketDescription: 1,
                  TicketStatusID: 1,
                  TicketStatus: 1,
                  Created: {
                    $dateToString: {
                      date: { $toDate: '$Created' },
                      format: '%Y-%m-%dT%H:%M:%S',
                      timezone: 'Asia/Kolkata',
                    },
                  },
                },
              },
            ],
            totalCount: [{ $count: 'count' }],
            ticketStatusSummary: [
              {
                $project: {
                  TicketStatusID: 1,
                  TicketHeaderID: 1,
                  customStatus: {
                    $switch: {
                      branches: [
                        {
                          case: { $eq: ['$TicketStatusID', 109301] },
                          then: 'Open',
                        },
                        {
                          case: { $eq: ['$TicketStatusID', 109302] },
                          then: 'In-Progress',
                        },
                        {
                          case: { $eq: ['$TicketStatusID', 109304] },
                          then: 'Re-Open',
                        },
                      ],
                      default: 'Other',
                    },
                  },
                },
              },
              { $group: { _id: '$customStatus', count: { $sum: 1 } } },
            ],
          },
        },
      ];

      console.log(JSON.stringify(pipelineInfo));
      const aggResult = await db
        .collection('SLA_Ticket_listing')
        .aggregate(pipelineInfo, { allowDiskUse: true })
        .toArray();
      const result = aggResult[0] || {
        data: [],
        totalCount: [],
        ticketStatusSummary: [],
      };

      if (result.data.length === 0) {
        return {
          obj: [],
          message: { msg: 'Record Not Found', code: '0' },
          totalCount: 0,
          totalPages: 0,
        };
      }

      const ticketSummary = result.ticketStatusSummary.map((item) => ({
        Total: item.count.toString(),
        TicketStatus: item._id,
      }));

      return {
        obj: { status: ticketSummary, supportTicket: result.data },
        message: { msg: 'Fetched Success', code: '1' },
        totalCount: result.totalCount[0]?.count || 0,
        totalPages:
          pageSize > 0
            ? Math.ceil((result.totalCount[0]?.count || 0) / pageSize)
            : 1,
      };
    } catch (err) {
      console.error('Top-level error:', err);
      return { data: [], message: { msg: 'Error', code: '0' } };
    }
  }


  async AssignTicketService(payload: any) {
    try {
      const {
        ticketIds,
        assignedBy,
        assignedByName,
        assignedTo,
        assignToName,
        roleName,
        previousRoleName,
        stateID,
        mobileNo,
        districtID,
        ticketDescription,
        hasDocument,
      } = payload || {};

      if (typeof ticketIds !== 'string' || !ticketIds.trim()) {
        return {
          data: {},
          message: {
            msg: 'Provide ticketIds as a comma-separated list of ticket IDs.',
            code: '0',
          },
        };
      }

      const ticketIdArray = ticketIds
        .split(',')
        .map((id) => Number(id.trim()))
        .filter((id) => !isNaN(id));

      if (!ticketIdArray.length) {
        return {
          data: {},
          message: { msg: 'No valid ticket IDs provided.', code: '0' },
        };
      }

      const ticketCollection = this.db.collection('SLA_Ticket_listing');

      const now = new Date();
      const results: any[] = [];

      const roleMap: any = {
        0: 'INSURANCE_COMPANY',
        1: 'STATE_GOVT_ADMIN',
        2: 'STATE_GOVT_USER',
        3: 'DEPUTY_DIRECTOR',
      };

      for (const ticketId of ticketIdArray) {
        try {
          const ticket = await ticketCollection.findOne({
            SupportTicketID: ticketId,
          });
          if (!ticket) {
            results.push({
              ticketId,
              status: 'Failed',
              reasonCode: 'TICKET_NOT_FOUND',
              reason: 'Ticket not found.',
            });
            continue;
          }

          const assignmentData = {
            SupportTicketID: ticketId,
            SupportTicketNo: ticket.SupportTicketNo,
            TicketStatusID: ticket.TicketStatusID || null,
            TicketStatus: ticket.TicketStatus || null,
            assignedBy,
            assignedByName,
            assignedTo,
            assignToName,
            AssignedDate: now,
            UpdatedDate: now,
            AssigneeStateID: stateID || '',
            AssignedDistrictID: districtID || '',
            AssigneeMobileNo: mobileNo || '',
            AssigneRoleName: roleMap[roleName] || '',
            AssigneeRoleID: roleName,
            InsuranceCompanyId: ticket?.InsuranceCompanyID,
            InsuranceCompanyName: ticket?.InsuranceCompany,
            TicketComment: ticketDescription || '',
            PreviousRoleId: previousRoleName,
            PreviousRoleName: roleMap[previousRoleName],
            HasDocument: hasDocument,
          };

          const overwritten = await this.sequelize.transaction(
            async (transaction) => {
              const currentAssignee =
                await this.assignmentOutbox.lockAndGetAssignee(
                  ticketId,
                  transaction,
                );
              const sqlAssignmentData = {
                ...assignmentData,
                AssignedDistrictID: await this.resolveSqlDistrictId(
                  districtID,
                  transaction,
                ),
              };

              if (
                currentAssignee != null &&
                isSameAssignee(currentAssignee, assignedTo)
              ) {
                const latestSqlMapping = await this.getAssignedRoleMapping(
                  ticketId,
                  transaction,
                );
                const current =
                  latestSqlMapping &&
                  isSameAssignee(latestSqlMapping.UserID, currentAssignee)
                    ? latestSqlMapping
                    : await this.restoreCurrentSqlMapping(
                        ticketId,
                        currentAssignee,
                        latestSqlMapping?.reviewId ?? 0,
                        transaction,
                      );
                if (!current) {
                  throw new ConflictException(
                    'The current assignment mapping could not be verified for an update.',
                  );
                }
                const currentRole = current.RoleName || current.ToRole;
                const currentRoleId =
                  assignmentRoleIds.get(currentRole) ??
                  assignmentRoleIds.get(current.ToRole);
                const requestedRole = assignmentData.AssigneRoleName;
                const sameRole =
                  !requestedRole ||
                  requestedRole === currentRole ||
                  requestedRole === current.ToRole ||
                  (currentRoleId !== undefined &&
                    currentRoleId === Number(roleName));
                if (sameRole) {
                  const records = await this.updateAssignmentDetails(
                    sqlAssignmentData,
                    current,
                    transaction,
                  );
                  await this.assignmentOutbox.enqueue(
                    {
                      SupportTicketID: ticketId,
                      SupportTicketNo: ticket.SupportTicketNo,
                      assignedTo: current.UserID,
                      assignToName: records.roleUser.UserName ?? '',
                      AssignedDate: records.review.TicketHistoryDate ?? now,
                      UpdatedDate: now,
                      TicketStatusID: assignmentData.TicketStatusID,
                      TicketStatus: assignmentData.TicketStatus,
                      TicketComment: records.review.TicketDescription ?? '',
                      AssigneeStateID: records.roleUser.StateID ?? '',
                      AssignedDistrictID:
                        districtID || records.roleUser.DistrictID || '',
                      AssigneeMobileNo: records.roleUser.MobileNo ?? '',
                      AssigneRoleName: currentRole,
                      AssigneeRoleID: currentRoleId ?? null,
                    },
                    transaction,
                    true,
                  );
                  await this.roleMappingOutbox.enqueue(
                    ticketId,
                    { ...records, overwriteExisting: true },
                    transaction,
                  );
                  return true;
                }
              }

              const records = await this.InsertionIntoSql(
                sqlAssignmentData,
                transaction,
              );
              await this.assignmentOutbox.enqueue(assignmentData, transaction);
              await this.roleMappingOutbox.enqueue(
                ticketId,
                records,
                transaction,
              );
              return false;
            },
          );

          this.roleMappingOutbox.requestSync();
          results.push({
            ticketId,
            ticketNo: ticket.SupportTicketNo,
            status: 'Success',
            reasonCode: overwritten ? 'ASSIGNMENT_UPDATED' : 'ASSIGNED',
            reason: overwritten
              ? 'Existing assignment updated.'
              : 'Assigned successfully.',
          });
        } catch (error) {
          const validationError = error instanceof BadRequestException;
          const conflict = error instanceof ConflictException;
          if (!validationError && !conflict) {
            console.error('Ticket assignment failed', {
              ticketId,
              errorCode: error?.original?.code ?? error?.code ?? error?.name,
            });
          }
          results.push({
            ticketId,
            status: validationError || conflict ? 'Failed' : 'Error',
            reasonCode: validationError
              ? 'INVALID_DISTRICT'
              : conflict
                ? 'ASSIGNMENT_CONFLICT'
                : 'ASSIGNMENT_ERROR',
            reason:
              validationError || conflict
                ? error.message
                : 'Unable to save this assignment. Please try again.',
          });
        }
      }

      const successCount = results.filter((r) => r.status === 'Success').length;

      for (const item of results) {
        if (item.reasonCode === 'ASSIGNED') {
          await this.sendSMSToUser({
            ticket: item.ticketNo,
            mobileNO: item.AssigneeMobileNo,
            Name: assignToName,
          });
        }
      }

      const failedCount = results.length - successCount;
      let responseMessage = 'Success';
      if (
        !successCount &&
        results.every((item) => item.reason === results[0].reason)
      ) {
        responseMessage = results[0].reason;
      } else if (failedCount > 0) {
        const verb = results.some(
          (item) => item.reasonCode === 'ASSIGNMENT_UPDATED',
        )
          ? 'Processed'
          : 'Assigned';
        responseMessage = `${verb} ${successCount} of ${results.length} tickets. Check per-ticket results for details.`;
      } else if (
        results.every((item) => item.reasonCode === 'ASSIGNMENT_UPDATED')
      ) {
        responseMessage =
          results.length === 1
            ? 'Existing assignment updated.'
            : `Updated ${results.length} existing assignments.`;
      }
      return {
        data: {
          totalTickets: results.length,
          successCount,
          failedCount,
          details: results,
        },
        message: { msg: responseMessage, code: successCount ? '1' : '0' },
      };
    } catch (error) {
      console.error('Ticket assignment request failed', error?.name);
      return {
        data: {},
        message: {
          msg: 'Unable to process the assignment request. Please try again.',
          code: '0',
        },
      };
    }
  }

  async unassignTicket(payload: {
    SupportTicketID?: number | string;
    SupportTicketNo: string;
  }) {
    const ticketNo = payload?.SupportTicketNo;
    if (typeof ticketNo !== 'string' || !ticketNo.trim()) {
      throw new BadRequestException('SupportTicketNo is required');
    }

    const filter: { SupportTicketNo: string; SupportTicketID?: number } = {
      SupportTicketNo: ticketNo.trim(),
    };
    const rawTicketId = payload.SupportTicketID;
    if (rawTicketId !== undefined) {
      const numericInput =
        typeof rawTicketId === 'number' ||
        (typeof rawTicketId === 'string' && /^\d+$/.test(rawTicketId));
      const requestedId = numericInput ? Number(rawTicketId) : NaN;
      if (!Number.isSafeInteger(requestedId) || requestedId <= 0) {
        throw new BadRequestException(
          'SupportTicketID must be a positive integer',
        );
      }
      filter.SupportTicketID = requestedId;
    }

    const [ticket, duplicate] = await this.db
      .collection('SLA_Ticket_listing')
      .find(filter)
      .limit(2)
      .toArray();
    if (!ticket) {
      throw new NotFoundException(
        filter.SupportTicketID === undefined
          ? 'Ticket number not found'
          : 'Ticket ID and number do not match',
      );
    }
    if (duplicate) {
      throw new ConflictException('Multiple SLA records match the ticket details');
    }

    const ticketId = Number(ticket.SupportTicketID);
    if (!Number.isSafeInteger(ticketId) || ticketId <= 0) {
      throw new ConflictException(
        'SLA ticket record has an invalid SupportTicketID',
      );
    }

    const restored = await this.sequelize.transaction(async (transaction) => {
      const currentAssignee = await this.assignmentOutbox.lockAndGetAssignee(
        ticketId,
        transaction,
      );
      const latestSqlMapping = await this.getAssignedRoleMapping(ticketId, transaction);
      if (!latestSqlMapping) {
        throw new ConflictException('Ticket has no mapped assignment');
      }
      const current =
        currentAssignee == null || isSameAssignee(currentAssignee, latestSqlMapping.UserID)
          ? latestSqlMapping
          : await this.getSyncedCurrentRoleMapping(
              ticketId,
              currentAssignee,
              latestSqlMapping.reviewId,
              transaction,
            );
      if (!current) {
        throw new ConflictException('Current assignment and role mapping differ');
      }

      if (
        await this.roleMappingOutbox.isRestoredReview(
          ticketId,
          current.reviewId,
          transaction,
        )
      ) {
        return {
          to: current,
          reviewId: current.reviewId,
          alreadyRestored: true,
        };
      }

      const previous = await this.getAssignedRoleMapping(
        ticketId,
        transaction,
        current,
      );
      if (!previous) {
        throw new ConflictException(
          'No previous user or role assignment was found for this ticket.',
        );
      }

      const role = previous.RoleName || previous.ToRole;
      const previousRole = current.RoleName || current.ToRole;
      const now = new Date();
      const assignment = {
        SupportTicketID: ticketId,
        SupportTicketNo: ticket.SupportTicketNo,
        TicketStatusID: ticket.TicketStatusID ?? null,
        TicketStatus: ticket.TicketStatus ?? null,
        assignedBy: null,
        assignedByName: assignmentRestoreActor,
        assignedTo: previous.UserID,
        assignToName: previous.UserName ?? '',
        AssignedDate: now,
        UpdatedDate: now,
        AssigneeStateID: previous.StateID ?? '',
        AssignedDistrictID: previous.DistrictID ?? '',
        AssigneeMobileNo: previous.MobileNo ?? '',
        AssigneRoleName: role,
        AssigneeRoleID:
          assignmentRoleIds.get(role) ??
          assignmentRoleIds.get(previous.ToRole) ??
          null,
        InsuranceCompanyId: ticket.InsuranceCompanyID,
        InsuranceCompanyName: ticket.InsuranceCompany,
        TicketComment: `Returned to the previous assignee from review ${current.reviewId}`,
        PreviousRoleId:
          assignmentRoleIds.get(previousRole) ??
          assignmentRoleIds.get(current.ToRole) ??
          null,
        PreviousRoleName: previousRole,
      };
      const records = await this.InsertionIntoSql(
        assignment,
        transaction,
        previous,
      );
      if (
        records.review.TicketAssignedReviewHistoryID <= current.reviewId ||
        records.roleUser.TicketRoleUserID <= current.TicketRoleUserID
      ) {
        throw new ConflictException('Restored assignment IDs must be newer than the current assignment');
      }
      await this.assignmentOutbox.enqueue(assignment, transaction);
      await this.roleMappingOutbox.enqueue(
        ticketId,
        records,
        transaction,
        current.reviewId,
      );
      return {
        to: previous,
        reviewId: records.review.TicketAssignedReviewHistoryID,
        alreadyRestored: false,
      };
    });

    this.roleMappingOutbox.requestSync();
    return {
      SupportTicketID: ticketId,
      SupportTicketNo: ticket.SupportTicketNo,
      restoredUserId: restored.to.UserID,
      restoredRole: restored.to.ToRole,
      reviewId: restored.reviewId,
      alreadyRestored: restored.alreadyRestored,
    };
  }

  private async getSyncedCurrentRoleMapping(
    ticketId: number,
    currentAssignee: string | number,
    latestSqlReviewId: number,
    transaction: Transaction,
  ): Promise<AssignmentRoleMapping | undefined> {
    const records = await this.getVerifiedOutboxAssignment(
      ticketId,
      currentAssignee,
      latestSqlReviewId,
      transaction,
    );
    if (!records) return;
    const { review, roleUser } = records;
    const reviewId = review.TicketAssignedReviewHistoryID;

    const latestMongoReview = await this.db
      .collection('support_ticket_assigned_review_master')
      .findOne(
        { SupportTicketID: ticketId, IsTicketAssigned: 1 },
        {
          sort: { TicketHistoryDate: -1, InsertDateTime: -1, _id: -1 },
          projection: { TicketAssignedReviewHistoryID: 1, ToRole: 1 },
        },
      );
    if (
      latestMongoReview?.TicketAssignedReviewHistoryID !== reviewId ||
      latestMongoReview.ToRole !== review.ToRole
    ) {
      return;
    }

    const publishedMapping = await this.db
      .collection<AssignmentRoleMapping>(
        'support_ticket_assigned_role_user_master',
      )
      .findOne({
        SupportTicketID: ticketId,
        TicketRoleUserID: roleUser.TicketRoleUserID,
        TicketAssignedReviewHistoryID: reviewId,
        UserID: roleUser.UserID,
        ToRole: review.ToRole,
      });
    if (!publishedMapping) return;
    return { ...publishedMapping, reviewId };
  }

  private async getVerifiedOutboxAssignment(
    ticketId: number,
    currentAssignee: string | number,
    latestSqlReviewId: number,
    transaction: Transaction,
  ): Promise<AssignmentReviewRecords | undefined> {
    const records = await this.roleMappingOutbox.getLatestSyncedRecords(
      ticketId,
      transaction,
    );
    if (!records) return;
    const { review, roleUser } = records;
    const reviewId = review?.TicketAssignedReviewHistoryID;

    // The latest synced event must identify the same current assignee and ticket.
    if (
      !Number.isSafeInteger(reviewId) ||
      reviewId <= latestSqlReviewId ||
      review.SupportTicketID !== ticketId ||
      review.IsTicketAssigned !== 1 ||
      typeof review.ToRole !== 'string' ||
      !review.ToRole ||
      roleUser?.SupportTicketID !== ticketId ||
      roleUser.TicketAssignedReviewHistoryID !== reviewId ||
      roleUser.ToRole !== review.ToRole ||
      !Number.isSafeInteger(roleUser.TicketRoleUserID) ||
      !isSameAssignee(currentAssignee, roleUser.UserID)
    ) {
      return;
    }
    return records;
  }

  private async restoreCurrentSqlMapping(
    ticketId: number,
    currentAssignee: string | number,
    latestSqlReviewId: number,
    transaction: Transaction,
  ): Promise<AssignmentRoleMapping | undefined> {
    const records = await this.getVerifiedOutboxAssignment(
      ticketId,
      currentAssignee,
      latestSqlReviewId,
      transaction,
    );
    if (!records) return;
    const { review, roleUser } = records;
    const reviewId = review.TicketAssignedReviewHistoryID;
    const roleUserId = roleUser.TicketRoleUserID;

    const mongoReviews = this.db.collection(
      'support_ticket_assigned_review_master',
    );
    const mongoMappings = this.db.collection(
      'support_ticket_assigned_role_user_master',
    );
    const [latestMongoReview, existingMongoReview, existingMongoMapping] =
      await Promise.all([
        mongoReviews.findOne(
          { SupportTicketID: ticketId, IsTicketAssigned: 1 },
          {
            sort: { TicketHistoryDate: -1, InsertDateTime: -1, _id: -1 },
            projection: { TicketAssignedReviewHistoryID: 1 },
          },
        ),
        mongoReviews.findOne(
          { TicketAssignedReviewHistoryID: reviewId },
          {
            projection: { SupportTicketID: 1, ToRole: 1, IsTicketAssigned: 1 },
          },
        ),
        mongoMappings.findOne(
          { TicketRoleUserID: roleUserId },
          {
            projection: {
              SupportTicketID: 1,
              TicketAssignedReviewHistoryID: 1,
              UserID: 1,
              ToRole: 1,
            },
          },
        ),
      ]);
    if (
      latestMongoReview?.TicketAssignedReviewHistoryID > reviewId ||
      (existingMongoReview &&
        (existingMongoReview.SupportTicketID !== ticketId ||
          existingMongoReview.IsTicketAssigned !== 1 ||
          existingMongoReview.ToRole !== review.ToRole)) ||
      (existingMongoMapping &&
        (existingMongoMapping.SupportTicketID !== ticketId ||
          existingMongoMapping.TicketAssignedReviewHistoryID !== reviewId ||
          existingMongoMapping.ToRole !== review.ToRole ||
          !isSameAssignee(existingMongoMapping.UserID, currentAssignee)))
    ) {
      return;
    }

    const [existingReview] = await this.sequelize.query<
      AssignmentReviewRecords['review']
    >(
      `SELECT SupportTicketID, ToRole, IsTicketAssigned
       FROM support_ticket_assigned_review_master
       WHERE TicketAssignedReviewHistoryID = :reviewId FOR UPDATE`,
      { replacements: { reviewId }, transaction, type: QueryTypes.SELECT },
    );
    const [existingMapping] = await this.sequelize.query<
      AssignmentReviewRecords['roleUser']
    >(
      `SELECT SupportTicketID, TicketAssignedReviewHistoryID, UserID, ToRole
       FROM support_ticket_assigned_role_user_master
       WHERE TicketRoleUserID = :roleUserId FOR UPDATE`,
      { replacements: { roleUserId }, transaction, type: QueryTypes.SELECT },
    );
    if (
      (existingReview &&
        (existingReview.SupportTicketID !== ticketId ||
          existingReview.IsTicketAssigned !== 1 ||
          existingReview.ToRole !== review.ToRole)) ||
      (existingMapping &&
        (existingMapping.SupportTicketID !== ticketId ||
          existingMapping.TicketAssignedReviewHistoryID !== reviewId ||
          existingMapping.ToRole !== review.ToRole ||
          !isSameAssignee(existingMapping.UserID, currentAssignee)))
    ) {
      return;
    }

    const queryInterface = this.sequelize.getQueryInterface();
    if (!existingReview) {
      await queryInterface.bulkInsert(
        'support_ticket_assigned_review_master',
        [review],
        { transaction },
      );
    }
    if (!existingMapping) {
      await queryInterface.bulkInsert(
        'support_ticket_assigned_role_user_master',
        [roleUser],
        { transaction },
      );
    }

    const restored = await this.getAssignedRoleMapping(ticketId, transaction);
    if (
      restored?.reviewId !== reviewId ||
      restored.TicketRoleUserID !== roleUserId
    ) {
      throw new ConflictException(
        'The recovered assignment mapping could not be verified.',
      );
    }
    return restored;
  }

  private async getAssignedRoleMapping(
    ticketId: number,
    transaction: Transaction,
    previousTo?: AssignmentRoleMapping,
  ): Promise<AssignmentRoleMapping | undefined> {
    const reviewRole = assignmentRoleKeySql('review.ToRole');
    const mappingRole = assignmentRoleKeySql('mapping.ToRole');
    const [mapping] = await this.sequelize.query<
      AssignmentRoleMapping & { assigneeCount: number | string }
    >(
      `SELECT matched.*
       FROM (
         SELECT review.TicketAssignedReviewHistoryID AS reviewId,
                mapping.TicketRoleUserID, mapping.UserID, mapping.UserName,
                review.ToRole, mapping.RoleName, mapping.StateID, mapping.DistrictID,
                mapping.MobileNo, ${reviewRole} AS roleKey,
                COUNT(*) OVER (PARTITION BY review.TicketAssignedReviewHistoryID) AS assigneeCount
         FROM support_ticket_assigned_review_master AS review
         JOIN support_ticket_assigned_role_user_master AS mapping
           ON mapping.SupportTicketID = review.SupportTicketID
          AND mapping.TicketAssignedReviewHistoryID = review.TicketAssignedReviewHistoryID
          AND BINARY (${mappingRole}) = BINARY (${reviewRole})
         WHERE review.SupportTicketID = :ticketId AND review.IsTicketAssigned = 1
           AND mapping.UserID <> '' AND mapping.ToRole <> ''
           AND (:beforeReviewId IS NULL OR review.TicketAssignedReviewHistoryID < :beforeReviewId)
       ) AS matched
       WHERE :currentUserId IS NULL
          OR BINARY matched.UserID <> BINARY :currentUserId
          OR BINARY matched.roleKey <> BINARY :currentRole
       ORDER BY matched.reviewId DESC, matched.TicketRoleUserID DESC
       LIMIT 1`,
      {
        replacements: {
          ticketId,
          beforeReviewId: previousTo?.reviewId ?? null,
          currentUserId: previousTo?.UserID ?? null,
          currentRole:
            previousTo?.ToRole === 'STATEADMIN'
              ? 'STATE_GOVT_ADMIN'
              : previousTo?.ToRole === 'STATEUSER'
                ? 'STATE_GOVT_USER'
                : previousTo?.ToRole ?? null,
        },
        transaction,
        type: QueryTypes.SELECT,
      },
    );
    if (mapping && Number(mapping.assigneeCount) > 1) {
      throw new ConflictException(
        'Multiple assignees found for an assignment review',
      );
    }
    return mapping;
  }

  private async resolveSqlDistrictId(
    districtId: string | number | null | undefined,
    transaction: Transaction,
  ): Promise<number | null> {
    if (districtId == null) return null;

    const value = String(districtId).trim();
    if (!value) return null;
    if (/^\d+$/.test(value)) {
      const numericId = Number(value);
      if (numericId <= 2147483647) return numericId;
    }

    const [district] = await this.sequelize.query<{ DistrictMasterID: number }>(
      `SELECT DistrictMasterID
       FROM krishi_rakshak_pro.district_master
       WHERE DistrictCodeAlpha = :districtId`,
      {
        replacements: { districtId: value },
        transaction,
        type: QueryTypes.SELECT,
      },
    );
    if (!district) {
      throw new BadRequestException(
        'District ID was not found. Check districtID and try again.',
      );
    }
    return district.DistrictMasterID;
  }
  private async updateAssignmentDetails(
    assignment: {
      SupportTicketID: number;
      TicketStatusID: number | null;
      TicketComment: string;
      assignToName?: string;
      AssignedDistrictID: number | null;
      AssigneeStateID: string;
      AssigneeMobileNo: string;
    },
    current: AssignmentRoleMapping,
    transaction: Transaction,
  ): Promise<AssignmentReviewRecords> {
    const replacements = {
      ticketId: assignment.SupportTicketID,
      reviewId: current.reviewId,
      roleUserId: current.TicketRoleUserID,
      toRole: current.ToRole,
      statusId: assignment.TicketStatusID,
      description: assignment.TicketComment || null,
      userName: assignment.assignToName || null,
      districtId: assignment.AssignedDistrictID,
      stateId: assignment.AssigneeStateID || null,
      mobileNo: assignment.AssigneeMobileNo || null,
    };
    await this.sequelize.query(
      `UPDATE support_ticket_assigned_review_master
       SET TicketStatusID = COALESCE(:statusId, TicketStatusID),
           TicketDescription = COALESCE(:description, TicketDescription)
       WHERE SupportTicketID = :ticketId AND TicketAssignedReviewHistoryID = :reviewId`,
      { replacements, transaction, type: QueryTypes.UPDATE },
    );
    await this.sequelize.query(
      `UPDATE support_ticket_assigned_role_user_master
       SET ToRole = :toRole,
           UserName = COALESCE(:userName, UserName),
           DistrictID = COALESCE(:districtId, DistrictID),
           StateID = COALESCE(:stateId, StateID),
           MobileNo = COALESCE(:mobileNo, MobileNo)
       WHERE SupportTicketID = :ticketId AND TicketAssignedReviewHistoryID = :reviewId
         AND TicketRoleUserID = :roleUserId`,
      { replacements, transaction, type: QueryTypes.UPDATE },
    );
    return this.loadAssignmentReviewRecords(
      current.reviewId,
      current.TicketRoleUserID,
      transaction,
    );
  }

  async InsertionIntoSql(
    payload: any,
    transaction: Transaction,
    previousMapping?: AssignmentRoleMapping,
  ) {
    const replacements = {
      ticketId: payload.SupportTicketID,
      assignedBy: payload.assignedBy,
      assignedTo: payload.assignedTo,
      ticketStatusId: payload.TicketStatusID,
      description: '`' + payload.TicketComment + '`',
      role: payload.AssigneRoleName,
      toRole: previousMapping?.ToRole ?? payload.AssigneRoleName,
      districtId: payload.AssignedDistrictID,
      username: payload.assignToName,
      mobileNo: payload.AssigneeMobileNo,
      hasDocument: payload.HasDocument,
    };

    const [reviewId] = await this.sequelize.query(
      `INSERT INTO support_ticket_assigned_review_master
        (SupportTicketID, TicketHistoryDate, AgentUserID, TicketStatusID,
         TicketDescription, IsReply, AttachmentPath, IsTicketAssigned,
         HasDocument, ToRole, RoleName, InsertUserID, InsertDateTime)
       VALUES (:ticketId, NOW(), :assignedBy, :ticketStatusId, :description,
         0, '', 1, :hasDocument, :toRole, :role, :assignedBy, NOW())`,
      { replacements, transaction, type: QueryTypes.INSERT },
    );
    const [roleUserId] = await this.sequelize.query(
      previousMapping
        ? `INSERT INTO support_ticket_assigned_role_user_master
             (TicketAssignedReviewHistoryID, SupportTicketID, UserID, UserName,
              DistrictID, DistrictName, MobileNo, StateID, StateName, BankID,
              BankName, BranchID, BranchName, ToRole, RoleName, InsertUserID, InsertDateTime)
           SELECT :reviewId, SupportTicketID, UserID, UserName, DistrictID,
                  DistrictName, MobileNo, StateID, StateName, BankID, BankName,
                  BranchID, BranchName, :toRole, :role, :assignedBy, NOW()
           FROM support_ticket_assigned_role_user_master
           WHERE TicketRoleUserID = :previousMappingId AND SupportTicketID = :ticketId`
        : `INSERT INTO support_ticket_assigned_role_user_master
             (TicketAssignedReviewHistoryID, SupportTicketID, UserID, UserName,
              DistrictID, MobileNo, ToRole, RoleName, InsertUserID, InsertDateTime)
           VALUES (:reviewId, :ticketId, :assignedTo, :username, :districtId, :mobileNo,
                   :toRole, :role, :assignedBy, NOW())`,
      {
        replacements: {
          ...replacements,
          reviewId,
          previousMappingId: previousMapping?.TicketRoleUserID,
        },
        transaction,
        type: QueryTypes.INSERT,
      },
    );

    return this.loadAssignmentReviewRecords(reviewId, roleUserId, transaction);
  }

  private async loadAssignmentReviewRecords(
    reviewId: number,
    roleUserId: number,
    transaction: Transaction,
  ): Promise<AssignmentReviewRecords> {
    // Replicate the stored SQL values, including generated IDs and database defaults.
    const [review] = await this.sequelize.query<
      AssignmentReviewRecords['review']
    >(
      `SELECT * FROM support_ticket_assigned_review_master
       WHERE TicketAssignedReviewHistoryID = :reviewId`,
      { replacements: { reviewId }, transaction, type: QueryTypes.SELECT },
    );
    const [roleUser] = await this.sequelize.query<
      AssignmentReviewRecords['roleUser']
    >(
      `SELECT * FROM support_ticket_assigned_role_user_master
       WHERE TicketRoleUserID = :roleUserId`,
      { replacements: { roleUserId }, transaction, type: QueryTypes.SELECT },
    );
    if (!review || !roleUser) {
      throw new Error(
        'Could not load the inserted assignment review and user mapping',
      );
    }

    return { review, roleUser };
  }

  async InsertionIntoSql_01_12_2026(payload: any, transaction?: any) {
    console.log(payload, 'ss');

    try {
      const formattedPayload = {
        SupportTicketID: payload.SupportTicketID,
        SupportTicketNo: payload.SupportTicketNo,
        TicketStatusID: payload.TicketStatusID,
        TicketStatus: payload.TicketStatus,

        AssignedBy: payload.assignedBy,
        AssignedByName: payload.assignedByName,
        AssignedTo: payload.assignedTo,
        AssignToName: payload.assignToName,

        AssignedDate: payload.AssignedDate,
        UpdatedDate: payload.UpdatedDate,

        AssigneeStateID: payload.AssigneeStateID,
        AssignedDistrictID: payload.AssignedDistrictID ?? null,
        AssigneeMobileNo: payload.AssigneeMobileNo,
        AssigneRoleName: payload.AssigneRoleName,
        AssigneeRoleID: payload.AssigneeRoleID,

        InsuranceCompanyId: payload.InsuranceCompanyId,
        InsuranceCompanyName: payload.InsuranceCompanyName,

        TicketComment: payload.TicketComment,
        PreviousRoleId: payload.PreviousRoleId,
        PreviousRoleName: payload.PreviousRoleName,
      };

      const query = `
      INSERT INTO krishi_rakshak_pro.krph_ticket_assignment (
        SupportTicketID,
        AssigneRoleName,
        AssignedDate,
        AssignedDistrictID,
        AssigneeMobileNo,
        AssigneeRoleID,
        AssigneeStateID,
        InsuranceCompanyId,
        InsuranceCompanyName,
        PreviousRoleId,
        PreviousRoleName,
        SupportTicketNo,
        TicketComment,
        TicketStatus,
        TicketStatusID,
        UpdatedDate,
        AssignToName,
        AssignedBy,
        AssignedByName,
        AssignedTo
      ) VALUES (
        :SupportTicketID,
        :AssigneRoleName,
        :AssignedDate,
        :AssignedDistrictID,
        :AssigneeMobileNo,
        :AssigneeRoleID,
        :AssigneeStateID,
        :InsuranceCompanyId,
        :InsuranceCompanyName,
        :PreviousRoleId,
        :PreviousRoleName,
        :SupportTicketNo,
        :TicketComment,
        :TicketStatus,
        :TicketStatusID,
        :UpdatedDate,
        :AssignToName,
        :AssignedBy,
        :AssignedByName,
        :AssignedTo
      );
    `;

      await this.sequelize.query(query, {
        replacements: formattedPayload,
        type: QueryTypes.INSERT,
        transaction,
      });
    } catch (error) {
      console.error('InsertionIntoSql Error:', error);
      throw error;
    }
  }

  async InsertionIntoSqlHistory(payload: any, transaction?: any) {
    try {
      const formattedPayload = {
        SupportTicketID: payload.SupportTicketID,
        AssigneRoleName: payload.AssigneRoleName,
        AssignedDate: payload.AssignedDate,
        AssignedDistrictID: payload.AssignedDistrictID ?? null,
        AssigneeMobileNo: payload.AssigneeMobileNo,
        AssigneeRoleID: payload.AssigneeRoleID,
        AssigneeStateID: payload.AssigneeStateID,
        InsuranceCompanyId: payload.InsuranceCompanyId,
        InsuranceCompanyName: payload.InsuranceCompanyName,
        PreviousRoleId: payload.PreviousRoleId,
        PreviousRoleName: payload.PreviousRoleName,
        SupportTicketNo: payload.SupportTicketNo,
        TicketComment: payload.TicketComment,
        TicketStatus: payload.TicketStatus,
        TicketStatusID: payload.TicketStatusID,
        UpdatedDate: payload.UpdatedDate,
        AssignToName: payload.assignToName,
        AssignedBy: payload.assignedBy,
        AssignedByName: payload.assignedByName,
        AssignedTo: payload.assignedTo,
      };

      const query = `
      INSERT INTO krishi_rakshak_pro.krph_ticket_assignment_history (
        SupportTicketID,
        AssigneRoleName,
        AssignedDate,
        AssignedDistrictID,
        AssigneeMobileNo,
        AssigneeRoleID,
        AssigneeStateID,
        InsuranceCompanyId,
        InsuranceCompanyName,
        PreviousRoleId,
        PreviousRoleName,
        SupportTicketNo,
        TicketComment,
        TicketStatus,
        TicketStatusID,
        UpdatedDate,
        AssignToName,
        AssignedBy,
        AssignedByName,
        AssignedTo
      ) VALUES (
        :SupportTicketID,
        :AssigneRoleName,
        :AssignedDate,
        :AssignedDistrictID,
        :AssigneeMobileNo,
        :AssigneeRoleID,
        :AssigneeStateID,
        :InsuranceCompanyId,
        :InsuranceCompanyName,
        :PreviousRoleId,
        :PreviousRoleName,
        :SupportTicketNo,
        :TicketComment,
        :TicketStatus,
        :TicketStatusID,
        :UpdatedDate,
        :AssignToName,
        :AssignedBy,
        :AssignedByName,
        :AssignedTo
      );
    `;

      await this.sequelize.query(query, {
        replacements: formattedPayload,
        type: QueryTypes.INSERT,
        transaction,
      });
    } catch (error) {
      console.error('InsertionIntoSqlHistory Error:', error);
      throw error;
    }
  }

  async sendSMSToUser(payload) {
    try {
      const templateID = '1707176646596240405';

      const customTemplate = `Dear ${payload?.Name}, Grievance Ticket Number ${payload?.ticket} has been assigned to you for review and action. Please log in to the system and proceed as per the prescribed timelines. Portal: https://pmfby.gov.in/krph Regards CSC SPV/Ministry of Agriculture & Farmers Welfare Government of India`;
      const definedTemplate = await this.GetSingleUnicodeHex(customTemplate);
      const mobileNumber = this.normalizeMobileNumber(payload.mobileNO);

      const response = await axios.post(
        `https://bulksmsapi.vispl.in/?username=cscetrnapi3&password=csce_123&messageType=unicode&mobile=${mobileNumber}&senderId=CSCSPV&ContentID=${templateID}&EntityID=1301157363501533886&message=${definedTemplate}`,
      );

      if (response.status === 200) {
        const val = response.data.split('#');
        if (val.length === 0) {
          throw new Error('Could not send Message');
        }
        console.log('SMS Sent');

        const collection = 'SMS_Send_History_Records';
        const payloadForSms = {
          SupportTicketNo: payload?.ticket,
          SMSReferenceNo: val[2] || '',
          WhatsAppReferenceNo: '',
          TemplateID: templateID,
          MobileNo: mobileNumber,
          createdAt: new Date(),
        };
        await this.db.collection(collection).insertOne(payloadForSms);
      }
    } catch (err) {
      console.log(err);
    }
  }

  async normalizeMobileNumber(mobile) {
    if (!mobile) return '';

    let mobileNo = mobile.toString().replace(/\D/g, '');

    if (mobileNo.length === 10) {
      mobileNo = `91${mobileNo}`;
    }

    return mobileNo;
  }

  async GetSingleUnicodeHex(x) {
    let result = '',
      notation = '';
    for (let i = 0; i < x.length; i++)
      result += notation + ('000' + x[i].charCodeAt(0).toString(16)).substr(-4);
    return result;
  }

  async UserWiseState(payload: any) {
    try {
      const db = this.db;
      const utilService = new UtilService();

      if (!payload || typeof payload !== 'object') {
        return { data: [], msg: 'Invalid payload', code: '0' };
      }

      const userID = payload.userID;
      if (!userID) {
        return { data: [], msg: 'User ID required', code: '0' };
      }

      let userDetail;
      try {
        userDetail = await utilService.getSupportTicketUserDetail(userID);
      } catch {
        return { data: [], msg: 'Failed to fetch user details', code: '0' };
      }

      if (!userDetail?.responseDynamic) {
        return { data: [], msg: 'User not found', code: '0' };
      }

      let responseInfo;
      try {
        responseInfo = await utilService.unGZip(userDetail.responseDynamic);
      } catch {
        return { data: [], msg: 'Failed to process user data', code: '0' };
      }

      const item = responseInfo?.data?.user?.[0];
      if (!item) {
        return { data: [], msg: 'User not found', code: '0' };
      }

      let StateMasterID: number[] = [];
      try {
        const arr = await utilService.convertStringToArray(item.StateMasterID);
        StateMasterID = Array.isArray(arr)
          ? arr.map(Number).filter((n) => !isNaN(n))
          : [];
      } catch {
        return { data: [], msg: 'Invalid StateMasterID', code: '0' };
      }

      if (!StateMasterID.length) {
        return { data: [], msg: 'No states assigned', code: '0' };
      }

      const pipeline = [
        { $match: { StateMasterID: { $in: StateMasterID } } },
        {
          $group: {
            _id: '$StateMasterID',
            StateMasterName: { $first: '$StateMasterName' },
            StateCodeAlpha: { $first: '$StateCodeAlpha' },
          },
        },
        { $addFields: { order: { $indexOfArray: [StateMasterID, '$_id'] } } },
        { $sort: { order: 1 } },
        {
          $project: {
            _id: 0,
            StateMasterID: '$_id',
            StateName: '$StateMasterName',
            StateCodeAlpha: 1,
          },
        },
      ];

      let extractedData;
      try {
        extractedData = await db
          .collection('STATEMASTERSQL')
          .aggregate(pipeline)
          .toArray();
      } catch {
        return { data: [], msg: 'Failed to fetch state data', code: '0' };
      }

      return { data: extractedData, msg: 'Fetched successfully', code: '1' };
    } catch {
      return { data: [], msg: 'Unexpected error', code: '0' };
    }
  }

  async RoleWiseAssignedTickets(payload: any) {
    try {
      if (
        !payload ||
        !payload.loggedInUserId ||
        payload?.loggedInUserId == ''
      ) {
        return {
          data: [],
          message: { msg: 'loggedInUserId is required', code: '0' },
        };
      }

      const db = this.db;
      let {
        loggedInUserId,
        SupportTicketNo,
        ApplicationNo,
        TicketHeaderID,
        fromDate,
        toDate,
        page = 1,
        limit = 20,
      } = payload;

      TicketHeaderID = TicketHeaderID ? Number(TicketHeaderID) : null;

      const collection = db.collection('support_ticket_assigned_review_master');

      const fromDateISO = fromDate
        ? moment(fromDate, 'YYYY-MM-DD').startOf('day').toDate()
        : null;
      const toDateISO = toDate
        ? moment(toDate, 'YYYY-MM-DD').endOf('day').toDate()
        : null;

      const pipeline: any[] = [
        // Resolve latest assigned review for every ticket first.
        {
          $match: { IsTicketAssigned: 1 },
        },
        {
          $sort: { TicketHistoryDate: -1, InsertDateTime: -1, _id: -1 },
        },
        {
          $group: {
            _id: '$SupportTicketID',
            latestAssignedReview: { $first: '$$ROOT' },
          },
        },
        {
          $replaceRoot: { newRoot: '$latestAssignedReview' },
        },

        // Match the logged-in user from the role-user assignment for that review.
        {
          $lookup: {
            from: 'support_ticket_assigned_role_user_master',
            let: {
              supportTicketID: '$SupportTicketID',
              ticketAssignedReviewHistoryID: '$TicketAssignedReviewHistoryID',
              toRole: '$ToRole',
            },
            pipeline: [
              {
                $match: {
                  $expr: {
                    $and: [
                      { $eq: ['$SupportTicketID', '$$supportTicketID'] },
                      {
                        $eq: [
                          '$TicketAssignedReviewHistoryID',
                          '$$ticketAssignedReviewHistoryID',
                        ],
                      },
                      { $eq: ['$ToRole', '$$toRole'] },
                      { $eq: ['$UserID', loggedInUserId] },
                    ],
                  },
                },
              },
            ],
            as: 'AssignedUsers',
          },
        },
        {
          $unwind: '$AssignedUsers',
        },

        {
          $lookup: {
            from: 'SLA_Ticket_listing',
            localField: 'SupportTicketID',
            foreignField: 'SupportTicketID',
            as: 'TicketRecords',
          },
        },

        {
          $addFields: {
            TicketRecords: {
              $filter: {
                input: '$TicketRecords',
                as: 'ticket',
                cond: {
                  $and: [
                    { $eq: ["$$ticket.IsAssignedTicket", 1] },
                    SupportTicketNo ? { $eq: ["$$ticket.SupportTicketNo", SupportTicketNo] } : {},
                    ApplicationNo ? { $eq: ["$$ticket.ApplicationNo", ApplicationNo] } : {},
                    TicketHeaderID ? { $eq: ["$$ticket.TicketHeaderID", TicketHeaderID] } : {},
                    fromDateISO ? { $gte: ["$$ticket.Created", fromDateISO] } : {},
                    toDateISO ? { $lte: ["$$ticket.Created", toDateISO] } : {},
                  ],
                },
              },
            },
          },
        },

        {
          $group: {
            _id: '$AssignedUsers.UserID',
            TicketRecords: { $push: '$TicketRecords' },
          },
        },

        {
          $project: {
            _id: 0,
            userID: '$_id',
            TicketRecords: {
              $map: {
                input: {
                  $reduce: {
                    input: '$TicketRecords',
                    initialValue: [],
                    in: {
                      $concatArrays: ['$$value', { $ifNull: ['$$this', []] }],
                    },
                  },
                },
                as: 'record',
                in: {
                  SupportTicketID: '$$record.SupportTicketID',
                  CallerContactNumber: '$$record.CallerContactNumber',
                  CallingAudioFile: '$$record.CallingAudioFile',
                  TicketRequestorID: '$$record.TicketRequestorID',
                  StateCodeAlpha: '$$record.StateCodeAlpha',
                  StateMasterID: '$$record.StateMasterID',
                  DistrictMasterID: '$$record.DistrictMasterID',
                  VillageRequestorID: '$$record.VillageRequestorID',
                  NyayPanchayatID: '$$record.NyayPanchayatID',
                  NyayPanchayat: '$$record.NyayPanchayat',
                  GramPanchayatID: '$$record.GramPanchayatID',
                  GramPanchayat: '$$record.GramPanchayat',
                  CallerID: '$$record.CallerID',
                  CreationMode: '$$record.CreationMode',
                  SupportTicketNo: '$$record.SupportTicketNo',
                  RequestorUniqueNo: '$$record.RequestorUniqueNo',
                  RequestorName: '$$record.RequestorName',
                  RequestorMobileNo: '$$record.RequestorMobileNo',
                  RequestorAccountNo: '$$record.RequestorAccountNo',
                  RequestorAadharNo: '$$record.RequestorAadharNo',
                  TicketCategoryID: '$$record.TicketCategoryID',
                  CropCategoryOthers: '$$record.CropCategoryOthers',
                  CropStageMaster: '$$record.CropStageMaster',
                  CropStageMasterID: '$$record.CropStageMasterID',
                  TicketHeaderID: '$$record.TicketHeaderID',
                  SupportTicketTypeID: '$$record.SupportTicketTypeID',
                  RequestYear: '$$record.RequestYear',
                  RequestSeason: '$$record.RequestSeason',
                  TicketSourceID: '$$record.TicketSourceID',
                  TicketDescription: '$$record.TicketDescription',
                  LossDate: '$$record.LossDate',
                  LossTime: '$$record.LossTime',
                  OnTimeIntimationFlag: '$$record.OnTimeIntimationFlag',
                  VillageName: '$$record.VillageName',
                  ApplicationCropName: '$$record.ApplicationCropName',
                  CropName: '$$record.CropName',
                  AREA: '$$record.AREA',
                  DistrictRequestorID: '$$record.DistrictRequestorID',
                  PostHarvestDate: '$$record.PostHarvestDate',
                  TicketStatusID: '$$record.TicketStatusID',
                  StatusUpdateTime: '$$record.StatusUpdateTime',
                  StatusUpdateUserID: '$$record.StatusUpdateUserID',
                  ApplicationNo: '$$record.ApplicationNo',
                  InsuranceCompanyCode: '$$record.InsuranceCompanyCode',
                  InsuranceCompanyID: '$$record.InsuranceCompanyID',
                  InsurancePolicyNo: '$$record.InsurancePolicyNo',
                  InsurancePolicyDate: '$$record.InsurancePolicyDate',
                  InsuranceExpiryDate: '$$record.InsuranceExpiryDate',
                  BankMasterID: '$$record.BankMasterID',
                  AgentUserID: '$$record.AgentUserID',
                  SchemeID: '$$record.SchemeID',
                  AttachmentPath: '$$record.AttachmentPath',
                  HasDocument: '$$record.HasDocument',
                  Relation: '$$record.Relation',
                  RelativeName: '$$record.RelativeName',
                  SubDistrictID: '$$record.SubDistrictID',
                  SubDistrictName: '$$record.SubDistrictName',
                  PolicyPremium: '$$record.PolicyPremium',
                  PolicyArea: '$$record.PolicyArea',
                  PolicyType: '$$record.PolicyType',
                  LandSurveyNumber: '$$record.LandSurveyNumber',
                  LandDivisionNumber: '$$record.LandDivisionNumber',
                  PlotVillageName: '$$record.PlotVillageName',
                  PlotDistrictName: '$$record.PlotDistrictName',
                  PlotStateName: '$$record.PlotStateName',
                  ApplicationSource: '$$record.ApplicationSource',
                  CropShare: '$$record.CropShare',
                  IFSCCode: '$$record.IFSCCode',
                  FarmerShare: '$$record.FarmerShare',
                  CropSeasonName: '$$record.CropSeasonName',
                  TicketSourceName: '$$record.TicketSourceName',
                  TicketCategoryName: '$$record.TicketCategoryName',
                  TicketStatus: '$$record.TicketStatus',
                  InsuranceCompany: '$$record.InsuranceCompany',
                  TicketTypeName: '$$record.TicketTypeName',
                  StateMasterName: '$$record.StateMasterName',
                  DistrictMasterName: '$$record.DistrictMasterName',
                  TicketHeadName: '$$record.TicketHeadName',
                  BMCGCode: '$$record.BMCGCode',
                  BusinessRelationName: '$$record.BusinessRelationName',
                  CropLossDetailID: '$$record.CropLossDetailID',
                  CallingUniqueID: '$$record.CallingUniqueID',
                  CallingInsertUserID: '$$record.CallingInsertUserID',
                  CropStage: '$$record.CropStage',
                  CategoryHeadID: '$$record.CategoryHeadID',
                  Sos: '$$record.Sos',
                  IsSos: '$$record.IsSos',
                  TicketNCIPDocketNo: '$$record.TicketNCIPDocketNo',
                  FilterDistrictRequestorID:
                    '$$record.FilterDistrictRequestorID',
                  FilterStateID: '$$record.FilterStateID',
                  SchemeName: '$$record.SchemeName',
                  InsertUserID: '$$record.InsertUserID',
                  InsertIPAddress: '$$record.InsertIPAddress',
                  UpdateUserID: '$$record.UpdateUserID',
                  AgentName: '$$record.AgentName',
                  CreatedBY: '$$record.CreatedBY',
                  GRCTagging: { $ifNull: ['$$record.GRCTagging', null] },
                  IsAssignedTicket: '$$record.IsAssignedTicket',
                  CallingUserID: '$$record.CallingUserID',
                  CreatedAt: {
                    $dateToString: {
                      date: { $toDate: '$$record.Created' },
                      format: '%Y-%m-%dT%H:%M:%S',
                      timezone: 'Asia/Kolkata',
                    },
                  },
                },
              },
            },
          },
        },

        {
          $addFields: {
            TicketCount: { $size: { $ifNull: ['$TicketRecords', []] } },
          },
        },
        {
          $addFields: {
            TicketRecords: {
              $slice: [
                '$TicketRecords',
                (Number(page) - 1) * Number(limit),
                Number(limit),
              ],
            },
          },
        },
      ];

      const data = await collection.aggregate(pipeline).toArray();

      return {
        data: Array.isArray(data) && data.length ? data : [],
        message:
          Array.isArray(data) && data.length
            ? { msg: 'Success', code: '1' }
            : { msg: 'No Record Found', code: '0' },
      };
    } catch (error: any) {
      return {
        data: null,
        message: { msg: error?.message || 'Failed', code: '0' },
      };
    }
  }

  async uploadTicketPDFService(payload: any) {
    try {
      const {
        fileBuffer,
        fileName,
        SupportTicketID,
        SupportTicketNo,
        TicketHistoryID,
        TicketStatusID,
        LastTicketStatusID,
        RequestorMobileNo,
        UpdatedByID,
        UpdatedBy,
        UpdateDateTime,
      } = payload;

      if (
        !fileBuffer ||
        !(fileBuffer instanceof Buffer) ||
        fileBuffer.length === 0
      ) {
        throw new Error('Invalid or missing fileBuffer');
      }

      if (!fileName || typeof fileName !== 'string' || !fileName.trim()) {
        throw new Error('Invalid or missing fileName');
      }

      if (!SupportTicketID || !TicketHistoryID) {
        throw new Error('Missing essential ticket identifiers');
      }

      const database = this.db;

      const uniqueHash = require('crypto').randomBytes(16).toString('hex');
      const timestamp = Date.now();
      const sanitizedName = fileName.replace(/[^a-zA-Z0-9.\-_]/g, '_');
      const safeFileName = `${timestamp}_${uniqueHash}_${sanitizedName}`;

      const FormData = require('form-data');
      const form = new FormData();
      form.append('filePath', 'krph_reports/October2025/');
      form.append('uploadedBy', 'KRPH');
      form.append('documents', fileBuffer, {
        filename: safeFileName,
        contentType: 'application/pdf',
      });

      const axios = require('axios');
      const response = await axios.post(
        'https://pmfby.gov.in/krphapi/FGMS/GCPFileUpload',
        form,
        {
          headers: { ...form.getHeaders() },
          maxContentLength: Infinity,
          maxBodyLength: Infinity,
          timeout: 30000,
          validateStatus: (status) => status >= 200 && status < 500,
        },
      );

      const responseData = response.data;
      if (!responseData || responseData.responseCode !== '1') {
        throw new Error(
          responseData?.responseMessage || 'External file upload failed',
        );
      }

      let gcpDownloadUrl = '';
      try {
        const compressedBuffer = Buffer.from(
          responseData.responseDynamic || '',
          'base64',
        );
        if (!compressedBuffer || compressedBuffer.length === 0)
          throw new Error('Empty compressed response');

        const { gunzipSync } = require('zlib');
        const decompressedBuffer = gunzipSync(compressedBuffer);
        if (!decompressedBuffer || decompressedBuffer.length === 0)
          throw new Error('Failed to decompress response');

        const uploadedFiles = JSON.parse(decompressedBuffer.toString());
        if (!Array.isArray(uploadedFiles) || !uploadedFiles[0]?.gcsUrl) {
          throw new Error('Invalid response structure from GCP upload');
        }

        gcpDownloadUrl = uploadedFiles[0].gcsUrl;
        if (!gcpDownloadUrl.startsWith('https://')) {
          throw new Error('Invalid GCP download URL');
        }
      } catch (err) {
        throw new Error(
          'Failed to parse or decompress upload response: ' + err,
        );
      }

      const craftedPayloadForDB = {
        SupportTicketID,
        SupportTicketNo: SupportTicketNo || '',
        TicketHistoryID,
        TicketStatusID: TicketStatusID || null,
        LastTicketStatusID: LastTicketStatusID || null,
        RequestorMobileNo: RequestorMobileNo || null,
        UpdatedByID: UpdatedByID || null,
        UpdatedBy: UpdatedBy || 'Unknown',
        UpdateDateTime: UpdateDateTime || new Date().toISOString(),
        gcpDownloadUrl,
      };

      const insertedRecords = await this.InsertToDBService(
        craftedPayloadForDB,
        database,
      );
      if (!insertedRecords || !insertedRecords.ticketUrl) {
        throw new Error('Database insertion failed');
      }

      return {
        data: insertedRecords.ticketUrl,
        message: {
          msg: 'PDF uploaded successfully to GCP and ticket info processed',
          code: 1,
        },
      };
    } catch (err: any) {
      console.error('[uploadTicketPDFService] Error:', err);
      return {
        data: null,
        message: {
          msg: err instanceof Error ? err.message : 'Unknown error occurred',
          code: 500,
        },
      };
    }
  }

  async InsertToDBService(payload: any, db: any) {
    try {
      if (!payload || typeof payload !== 'object') {
        throw new Error('Invalid payload');
      }

      if (!db) {
        throw new Error('Database instance is required');
      }

      const collectionName = 'KRPH_Ticket_PDF_History';

      try {
        const collections = await db
          .listCollections({ name: collectionName })
          .toArray();
        if (!Array.isArray(collections)) {
          throw new Error('Failed to list collections from DB');
        }
        if (collections.length === 0) {
          await db.createCollection(collectionName);
        }
      } catch (err) {
        throw new Error('Failed to verify or create collection: ' + err);
      }

      const toNumber = (value: any) => {
        const num = Number(value);
        return isNaN(num) ? null : num;
      };

      const document = {
        SupportTicketID: toNumber(payload.SupportTicketID),
        SupportTicketNo: payload.SupportTicketNo || '',
        TicketHistoryID: toNumber(payload.TicketHistoryID),
        TicketStatusID: toNumber(payload.TicketStatusID),
        TicketStatus: payload.TicketStatusID
          ? await this.utilServices.getStatusName(
              toNumber(payload.TicketStatusID),
            )
          : 'Unknown',
        LastTicketStatusID: toNumber(payload.LastTicketStatusID),
        LastTicketStatus: payload.LastTicketStatusID
          ? await this.utilServices.getStatusName(
              toNumber(payload.LastTicketStatusID),
            )
          : 'Unknown',
        RequestorMobileNo: payload?.RequestorMobileNo,
        TicketFileURl: payload.gcpDownloadUrl || '',
        UpdatedByID: toNumber(payload.UpdatedByID),
        UpdatedBy: payload.UpdatedBy || 'Unknown',
        UpdateDateTime: payload.UpdateDateTime || new Date().toISOString(),
        InsertedDateTime: new Date(),
      };

      const result = await db.collection(collectionName).insertOne(document);
      if (!result?.insertedId) {
        throw new Error('Failed to insert document into database');
      }

      return {
        success: true,
        ticketUrl: document.TicketFileURl,
        message: 'Ticket PDF info inserted successfully',
      };
    } catch (err: any) {
      const msg = err instanceof Error ? err.message : 'Unknown error occurred';
      return {
        success: false,
        message: msg,
      };
    }
  }

  async syncAudioFiles(payload: any) {
    try {
      console.log('🔍 Starting Audio Sync Process...');

      const db = this.db;
      const sourceCollection = db.collection('KRPH_Calling_CDR_files_paths');
      const targetCollection = db.collection('SLA_Ticket_listing');
      const logCollection = db.collection('KRPH_Sync_Log');

      let syncedCount = 0;
      let failedCount = 0;

      console.log('📡 Fetching records to sync...');

      const sourceData = await sourceCollection
        .find({
          $or: [{ isSynced: { $exists: false } }, { isSynced: false }],
        })
        .project({ uniqueId: 1, path: 1 })
        .toArray();

      console.log(`📁 Total records found: ${sourceData.length}`);

      let processed = 0;

      for (const item of sourceData) {
        processed++;

        console.log(
          `🔧 Processing ${processed}/${sourceData.length} | UniqueID: ${item.uniqueId}`,
        );

        const result = await targetCollection.findOneAndUpdate(
          { CallingUniqueID: item.uniqueId },
          { $set: { CallingAudioFile: item.path } },
          { returnDocument: 'after' },
        );

        if (result?.value) {
          syncedCount++;
          console.log(`   ✅ Synced: ${item.uniqueId}`);

          await sourceCollection.updateOne(
            { _id: item._id },
            {
              $set: {
                isSynced: true,
                syncedAt: new Date(),
                syncStatus: 'success',
              },
            },
          );
        } else {
          failedCount++;
          console.log(`   ❌ Failed: ${item.uniqueId} (No match found)`);

          await sourceCollection.updateOne(
            { _id: item._id },
            {
              $set: {
                isSynced: false,
                syncedAt: new Date(),
                syncStatus: 'failed',
                error: 'Matching entry not found in SLA_Ticket_listing',
              },
            },
          );
        }
      }

      console.log('📦 Saving Sync Summary Log...');

      await logCollection.insertOne({
        executedAt: new Date(),
        totalProcessed: sourceData.length,
        synced: syncedCount,
        failed: failedCount,
        status:
          syncedCount > 0 && failedCount > 0
            ? 'PARTIAL'
            : failedCount === 0
              ? 'SUCCESS'
              : 'FAILED',
      });

      console.log(`
================ SUMMARY ================
Total Records    : ${sourceData.length}
Synced Successfully : ${syncedCount}
Failed to Sync      : ${failedCount}
Status              : ${syncedCount > 0 && failedCount > 0 ? 'PARTIAL' : failedCount === 0 ? 'SUCCESS' : 'FAILED'}
=========================================
    `);

      return {
        data: {
          total: sourceData.length,
          synced: syncedCount,
          failed: failedCount,
        },
        message: { msg: 'Mongo Sync Completed & Logged', code: 1 },
      };
    } catch (err) {
      console.error('❌ Error Occurred During Sync:', err);

      return {
        data: {},
        message: { msg: 'Sync failed', code: 0 },
      };
    }
  }

  async getPhotoServie(payload?: any) {
    try {
      const sourceFolder = '/home/pradeep/Desktop/DCIM/100D5600';
      const destinationFolder = '/home/pradeep/Desktop/filteredPhoto';

      const validNumbers = [
        '0007',
        '0011',
        '0013',
        '0018',
        '0023',
        '0041',
        '0053',
        '0073',
        '0078',
        '0105',
        '0118',
        '0129',
        '0139',
        '0148',
        '0151',
        '0205',
        '0229',
        '0236',
        '0244',
        '0260',
        '0264',
        '0269',
        '0273',
        '0276',
        '0292',
        '0302',
        '0306',
        '0313',
        '0322',
        '0323',
        '0326',
        '0332',
        '0345',
        '0354',
        '0362',
        '0365',
        '0367',
        '0380',
        '0403',
        '0407',
        '0411',
        '0416',
        '0427',
        '0443',
        '0449',
        '0463',
        '0465',
        '0469',
        '0475',
        '0478',
        '0479',
        '0482',
        '0493',
        '0496',
        '0502',
        '0506',
        '0510',
        '0513',
        '0528',
        '0537',
        '0540',
        '0542',
        '0550',
        '0552',
        '0554',
        '0560',
        '0567',
        '0570',
        '0572',
        '0575',
        '0579',
        '0583',
        '0592',
        '0597',
        '0598',
        '0601',
        '0602',
        '0608',
        '0613',
        '0615',
        '0617',
        '0618',
        '0625',
        '0627',
        '0631',
        '0637',
        '0639',
        '0642',
        '0643',
        '0650',
        '0657',
        '0665',
        '0667',
        '0680',
      ];

      if (!fs.existsSync(destinationFolder)) {
        fs.mkdirSync(destinationFolder, { recursive: true });
      }

      const files = fs.readdirSync(sourceFolder);

      const copiedFiles: string[] = [];
      const failedFiles: Array<{ file: string; error: string }> = [];
      const foundNumbers = new Set<string>();

      for (const file of files) {
        const match = file.match(/(\d{4})/);
        if (!match) continue;

        const fileNumber = match[1];

        if (validNumbers.includes(fileNumber)) {
          foundNumbers.add(fileNumber);

          const src = path.join(sourceFolder, file);
          const dest = path.join(destinationFolder, file);

          try {
            if (!fs.existsSync(dest)) {
              fs.copyFileSync(src, dest);
            }

            copiedFiles.push(file);
          } catch (error: any) {
            failedFiles.push({ file, error: error.message });
          }
        }
      }

      // Numbers not found in ANY file
      const missingNumbers = validNumbers.filter(
        (num) => !foundNumbers.has(num),
      );

      return {
        data: {
          totalCopied: copiedFiles.length,
          copiedFiles,
          missingNumbersCount: missingNumbers.length,
          missingNumbers,
          failedFilesCount: failedFiles.length,
          failedFiles,
        },
        message: { msg: 'Photo Sync Completed Successfully', code: 1 },
      };
    } catch (err) {
      console.log(err);

      return {
        data: null,
        message: { msg: 'Error while syncing photos', code: 0 },
      };
    }
  }

  async insuranceWiseTicketList(payload: any) {
    const { month, year } = payload;
    const message = { msg: '', code: '' };

    if (!month) {
      message.msg = 'Month is required';
      message.code = '1';
      return { data: {}, message };
    }

    if (!year) {
      message.msg = 'Year is required';
      message.code = '1';
      return { data: {}, message };
    }

    const startDate = new Date(year, month - 1, 1, 0, 0, 0, 0);
    const endDate = new Date(year, month, 1, 0, 0, 0, 0);

    const pipeline = [
      {
        $match: {
          AssignedDate: {
            $gte: startDate,
            $lt: endDate,
          },
        },
      },

      {
        $group: {
          _id: '$InsuranceCompanyId',
          InsuranceCompany: { $first: '$InsuranceCompanyName' },
          TicketCount: { $sum: 1 },
        },
      },
      {
        $project: {
          _id: 0,
          InsuranceCompanyId: '$_id',
          InsuranceCompany: 1,
          TicketCount: 1,
        },
      },
      {
        $sort: { TicketCount: -1 },
      },
    ];

    console.log(JSON.stringify(pipeline));
    const fetchedData = await this.db
      .collection('Ticket_Assignment')
      .aggregate(pipeline)
      .toArray();

    const getInsuranceCompany = await this.db
      .collection('KRPH_InsuranceMaster')
      .find({})
      .toArray();

    const normalize = this.normalize.bind(this);

    const insuranceCountMap = fetchedData.reduce((acc, fd) => {
      acc[normalize(fd.InsuranceCompany)] = fd.TicketCount;
      return acc;
    }, {});

    const conbinedData = getInsuranceCompany.map((item) => {
      const key = this.normalize(item.InsuranceMasterName);
      return {
        InsuranceCompanyId: item?.InsuranceMasterID,
        InsuranceCompany: item.InsuranceMasterName,
        AssignedTicketCount: insuranceCountMap[key] || 0,
      };
    });

    message.msg = 'Success';
    message.code = '1';
    const obj = {
      data: conbinedData,
    };

    return {
      data: obj,
      message,
    };
  }

  normalize(str = '') {
    return str
      .toUpperCase()
      .replace(/,/g, '') // remove commas
      .replace(/\s+/g, ' ') // normalize spaces
      .trim();
  }

  private getBucketAssignmentsPipeline(loginId: string | number) {
    return [
      {
        $match: {
          assignedBy: loginId.toString(),
          SupportTicketID: { $ne: null },
        },
      },
      { $sort: { AssignedDate: -1, _id: -1 } },
      {
        $group: {
          _id: '$SupportTicketID',
          latestAssignment: { $first: '$$ROOT' },
        },
      },
      { $replaceRoot: { newRoot: '$latestAssignment' } },
      {
        $lookup: {
          from: 'Ticket_Assignment',
          localField: 'SupportTicketID',
          foreignField: 'SupportTicketID',
          pipeline: [
            { $sort: { _assignmentOutboxId: -1, _id: -1 } },
            { $limit: 1 },
            { $project: { _id: 0, assignedBy: 1, assignedByName: 1 } },
          ],
          as: 'currentAssignment',
        },
      },
      {
        $match: {
          currentAssignment: {
            $not: {
              $elemMatch: {
                assignedBy: null,
                assignedByName: assignmentRestoreActor,
              },
            },
          },
        },
      },
    ];
  }

  async getBucketTicketCount(payload: any) {
    try {
      const { loginId } = payload;
      const [result] = await this.db
        .collection('Ticket_Assignment_History')
        .aggregate<{ count: number }>([
          ...this.getBucketAssignmentsPipeline(loginId),
          { $count: 'count' },
        ])
        .toArray();
      const count = result?.count ?? 0;
      return {
        data: count,
        message: { msg: 'Success', code: count > 0 ? '1' : '0' },
      };
    } catch (err) {
      console.log('Error while fetching bucket ticket count:', err);
      return { data: '', message: { msg: 'Error', code: '0' } };
    }
  }

  async getBucketTicket(payload: any) {
    try {
      const { loginId } = payload;
      let ticketData;
      const message = {
        msg: '',
        code: '',
      };
      const pipeline = [
        ...this.getBucketAssignmentsPipeline(loginId),
        { $sort: { AssignedDate: -1, _id: -1 } },
        {
          $project: {
            _id: 0,
            SupportTicketID: 1,
            SupportTicketNo: 1,
            assignedBy: 1,
            assignedTo: 1,
            AssignedDate: 1,
            AssigneeStateID: 1,
            AssigneeMobileNo: 1,
            AssigneeRoleName: 1,
            AssigneeRoleID: 1,
            AssigneRoleName: 1,
            assignToName: 1,
            assignedByName: 1,
          },
        },
        {
          $lookup: {
            from: 'SLA_Ticket_listing',
            localField: 'SupportTicketID',
            foreignField: 'SupportTicketID',
            pipeline: [{ $sort: { _id: -1 } }, { $limit: 1 }],
            as: 'Ticket',
          },
        },
        {
          $unwind: {
            path: '$Ticket',
            preserveNullAndEmptyArrays: true,
          },
        },
        {
          $lookup: {
            from: 'STATEMASTERDATA',
            localField: 'AssigneeStateID',
            foreignField: 'StateCodeAlpha',
            pipeline: [{ $sort: { _id: -1 } }, { $limit: 1 }],
            as: 'State',
          },
        },
        {
          $unwind: {
            path: '$State',
            preserveNullAndEmptyArrays: true,
          },
        },

        {
          $project: {
            _id: 0,
            SupportTicketID: 1,
            SupportTicketNo: 1,
            TicketStatusID: '$Ticket.TicketStatusID',
            TicketStatus: '$Ticket.TicketStatus',
            AssignedFrom: '$assignedBy',
            AssignedTo: '$assignedTo',
            AssignedDate: '$AssignedDate',
            AssignedStateID: '$AssigneeStateID',
            AssignedStateName: '$State.StateMasterName',
            AssignedStateCode: '$State.StateCodeAlpha',
            AssignedMobile: '$AssigneeMobileNo',
            AssignedRoleName: '$AssigneeRoleName',
            AssignedRoleID: '$AssigneeRoleID',
            AssigneRoleName: '$AssigneRoleName',
            AssignedUserName: '$assignToName',
            AssignedByName: '$assignedByName',

            TicketInformation: {
              SupportTicketID: '$Ticket.SupportTicketID',
              CallerContactNumber: '$Ticket.CallerContactNumber',
              CallingAudioFile: '$Ticket.CallingAudioFile',
              TicketRequestorID: '$Ticket.TicketRequestorID',
              StateCodeAlpha: '$Ticket.StateCodeAlpha',
              StateMasterID: '$Ticket.StateMasterID',
              DistrictMasterID: '$Ticket.DistrictMasterID',
              VillageRequestorID: '$Ticket.VillageRequestorID',
              NyayPanchayatID: '$Ticket.NyayPanchayatID',
              NyayPanchayat: '$Ticket.NyayPanchayat',
              GramPanchayatID: '$Ticket.GramPanchayatID',
              GramPanchayat: '$Ticket.GramPanchayat',
              CallerID: '$Ticket.CallerID',
              CreationMode: '$Ticket.CreationMode',
              SupportTicketNo: '$Ticket.SupportTicketNo',
              RequestorUniqueNo: '$Ticket.RequestorUniqueNo',
              RequestorName: '$Ticket.RequestorName',
              RequestorMobileNo: '$Ticket.RequestorMobileNo',
              RequestorAccountNo: '$Ticket.RequestorAccountNo',
              RequestorAadharNo: '$Ticket.RequestorAadharNo',
              TicketCategoryID: '$Ticket.TicketCategoryID',
              CropCategoryOthers: '$Ticket.CropCategoryOthers',
              CropStageMaster: '$Ticket.CropStageMaster',
              CropStageMasterID: '$Ticket.CropStageMasterID',
              TicketHeaderID: '$Ticket.TicketHeaderID',
              SupportTicketTypeID: '$Ticket.SupportTicketTypeID',
              RequestYear: '$Ticket.RequestYear',
              RequestSeason: '$Ticket.RequestSeason',
              TicketSourceID: '$Ticket.TicketSourceID',
              TicketDescription: '$Ticket.TicketDescription',
              LossDate: '$Ticket.LossDate',
              LossTime: '$Ticket.LossTime',
              OnTimeIntimationFlag: '$Ticket.OnTimeIntimationFlag',
              VillageName: '$Ticket.VillageName',
              ApplicationCropName: '$Ticket.ApplicationCropName',
              CropName: '$Ticket.CropName',
              AREA: '$Ticket.AREA',
              DistrictRequestorID: '$Ticket.DistrictRequestorID',
              PostHarvestDate: '$Ticket.PostHarvestDate',
              TicketStatusID: '$Ticket.TicketStatusID',
              StatusUpdateTime: '$Ticket.StatusUpdateTime',
              StatusUpdateUserID: '$Ticket.StatusUpdateUserID',
              ApplicationNo: '$Ticket.ApplicationNo',
              InsuranceCompanyCode: '$Ticket.InsuranceCompanyCode',
              InsuranceCompanyID: '$Ticket.InsuranceCompanyID',
              InsurancePolicyNo: '$Ticket.InsurancePolicyNo',
              InsurancePolicyDate: '$Ticket.InsurancePolicyDate',
              InsuranceExpiryDate: '$Ticket.InsuranceExpiryDate',
              BankMasterID: '$Ticket.BankMasterID',
              AgentUserID: '$Ticket.AgentUserID',
              SchemeID: '$Ticket.SchemeID',
              AttachmentPath: '$Ticket.AttachmentPath',
              HasDocument: '$Ticket.HasDocument',
              Relation: '$Ticket.Relation',
              RelativeName: '$Ticket.RelativeName',
              SubDistrictID: '$Ticket.SubDistrictID',
              SubDistrictName: '$Ticket.SubDistrictName',
              PolicyPremium: '$Ticket.PolicyPremium',
              PolicyArea: '$Ticket.PolicyArea',
              PolicyType: '$Ticket.PolicyType',
              LandSurveyNumber: '$Ticket.LandSurveyNumber',
              LandDivisionNumber: '$Ticket.LandDivisionNumber',
              PlotVillageName: '$Ticket.PlotVillageName',
              PlotDistrictName: '$Ticket.PlotDistrictName',
              PlotStateName: '$Ticket.PlotStateName',
              ApplicationSource: '$Ticket.ApplicationSource',
              CropShare: '$Ticket.CropShare',
              IFSCCode: '$Ticket.IFSCCode',
              FarmerShare: '$Ticket.FarmerShare',
              CropSeasonName: '$Ticket.CropSeasonName',
              TicketSourceName: '$Ticket.TicketSourceName',
              TicketCategoryName: '$Ticket.TicketCategoryName',
              TicketStatus: '$Ticket.TicketStatus',
              InsuranceCompany: '$Ticket.InsuranceCompany',
              TicketTypeName: '$Ticket.TicketTypeName',
              StateMasterName: '$Ticket.StateMasterName',
              DistrictMasterName: '$Ticket.DistrictMasterName',
              TicketHeadName: '$Ticket.TicketHeadName',
              BMCGCode: '$Ticket.BMCGCode',
              BusinessRelationName: '$Ticket.BusinessRelationName',
              CropLossDetailID: '$Ticket.CropLossDetailID',
              CallingUniqueID: '$Ticket.CallingUniqueID',
              CallingInsertUserID: '$Ticket.CallingInsertUserID',
              CropStage: '$Ticket.CropStage',
              CategoryHeadID: '$Ticket.CategoryHeadID',
              Sos: '$Ticket.Sos',
              IsSos: '$Ticket.IsSos',
              TicketNCIPDocketNo: '$Ticket.TicketNCIPDocketNo',
              FilterDistrictRequestorID: '$Ticket.FilterDistrictRequestorID',
              FilterStateID: '$Ticket.FilterStateID',
              SchemeName: '$Ticket.SchemeName',
              InsertUserID: '$Ticket.InsertUserID',
              InsertIPAddress: '$Ticket.InsertIPAddress',
              UpdateUserID: '$Ticket.UpdateUserID',
              AgentName: '$Ticket.AgentName',
              CreatedBY: '$Ticket.CreatedBY',
              CallingUserID: '$Ticket.CallingUserID',

              TicketReOpenDate: {
                $cond: {
                  if: {
                    $or: [
                      { $eq: ['$Ticket.TicketReOpenDate', null] },
                      { $eq: ['$Ticket.TicketReOpenDate', ''] },
                    ],
                  },
                  then: null,
                  else: {
                    $dateToString: {
                      date: { $toDate: '$Ticket.TicketReOpenDate' },
                      format: '%Y-%m-%dT%H:%M:%S',
                      timezone: 'Asia/Kolkata',
                    },
                  },
                },
              },

              InsertDateTime: {
                $cond: {
                  if: {
                    $or: [
                      { $eq: ['$Ticket.InsertDateTime', null] },
                      { $eq: ['$Ticket.InsertDateTime', ''] },
                    ],
                  },
                  then: null,
                  else: {
                    $dateToString: {
                      date: { $toDate: '$Ticket.InsertDateTime' },
                      format: '%Y-%m-%dT%H:%M:%S',
                      timezone: 'Asia/Kolkata',
                    },
                  },
                },
              },

              UpdateDateTime: {
                $cond: {
                  if: {
                    $or: [
                      { $eq: ['$Ticket.UpdateDateTime', null] },
                      { $eq: ['$Ticket.UpdateDateTime', ''] },
                    ],
                  },
                  then: null,
                  else: {
                    $dateToString: {
                      date: { $toDate: '$Ticket.UpdateDateTime' },
                      format: '%Y-%m-%dT%H:%M:%S',
                      timezone: 'Asia/Kolkata',
                    },
                  },
                },
              },

              SowingDate: {
                $cond: {
                  if: {
                    $or: [
                      { $eq: ['$Ticket.SowingDate', null] },
                      { $eq: ['$Ticket.SowingDate', ''] },
                    ],
                  },
                  then: null,
                  else: {
                    $dateToString: {
                      date: { $toDate: '$Ticket.SowingDate' },
                      format: '%Y-%m-%dT%H:%M:%S',
                      timezone: 'Asia/Kolkata',
                    },
                  },
                },
              },

              CreatedAt: {
                $dateToString: {
                  date: { $toDate: '$Ticket.Created' },
                  format: '%Y-%m-%dT%H:%M:%S',
                  timezone: 'Asia/Kolkata',
                },
              },
            },
          },
        },
      ];
      const getBucketData = await this.db
        .collection('Ticket_Assignment_History')
        .aggregate(pipeline)
        .toArray();
      if (getBucketData.length > 0) {
        ticketData = getBucketData;
        message['msg'] = 'Success';
        message['code'] = '1';
      } else {
        ticketData = [];
        message['msg'] = 'Success';
        message['code'] = '0';
      }

      return { data: ticketData, message: message };
    } catch (err) {
      console.log(err);
    }
  }

  async AssignedTicketByInsuranceService(payload: any) {
    try {
      const { insuranceCompanyId, year, month } = payload;

      if (!insuranceCompanyId) {
        return {
          data: {},
          message: {
            msg: 'Failed - Missing required field(s): insuranceCompanyId',
            code: '0',
          },
        };
      }

      const insuranceId = Number(insuranceCompanyId);
      const startDate = new Date(year, month - 1, 1); // 2025-12-01
      const endDate = new Date(year, month, 1);

      const statePipeline = this.buildAssignedTicketPipeline({
        InsuranceCompanyId: insuranceId,
        AssigneeStateID: { $exists: true, $ne: '' },
        AssignedDate: {
          $gte: startDate,
          $lt: endDate,
        },
      });

      const [stateAssigned] = await Promise.all([
        this.db
          .collection('Ticket_Assignment')
          .aggregate(statePipeline)
          .toArray(),
      ]);

      if (stateAssigned.length === 0) {
        return {
          data: {},
          message: { msg: 'Failed - No Record Found', code: '0' },
        };
      }
      const obj = {
        stateAssigned,
      };
      return {
        data: obj,
        message: { msg: 'Success', code: '1' },
      };
    } catch (err) {
      console.error(err);
      return {
        data: {},
        message: { msg: 'Internal Server Error', code: '0' },
      };
    }
  }

  private buildAssignedTicketPipeline(matchCondition: any) {
    return [
      { $match: matchCondition },

      {
        $lookup: {
          from: 'SLA_Ticket_listing',
          localField: 'SupportTicketID',
          foreignField: 'SupportTicketID',
          as: 'Ticket',
        },
      },
      {
        $unwind: {
          path: '$Ticket',
          preserveNullAndEmptyArrays: true,
        },
      },
      {
        $project: {
          assignedBy: 1,
          assignedTo: 1,
          assignToName: 1,
          AssignedDate: 1,
          AssigneeStateID: 1,
          AssigneRoleName: 1,

          SupportTicketID: '$Ticket.SupportTicketID',
          CallerContactNumber: '$Ticket.CallerContactNumber',
          CallingAudioFile: '$Ticket.CallingAudioFile',
          TicketRequestorID: '$Ticket.TicketRequestorID',
          StateCodeAlpha: '$Ticket.StateCodeAlpha',
          StateMasterID: '$Ticket.StateMasterID',
          DistrictMasterID: '$Ticket.DistrictMasterID',
          VillageRequestorID: '$Ticket.VillageRequestorID',
          NyayPanchayatID: '$Ticket.NyayPanchayatID',
          NyayPanchayat: '$Ticket.NyayPanchayat',
          GramPanchayatID: '$Ticket.GramPanchayatID',
          GramPanchayat: '$Ticket.GramPanchayat',
          CallerID: '$Ticket.CallerID',
          CreationMode: '$Ticket.CreationMode',
          SupportTicketNo: '$Ticket.SupportTicketNo',
          RequestorUniqueNo: '$Ticket.RequestorUniqueNo',
          RequestorName: '$Ticket.RequestorName',
          RequestorMobileNo: '$Ticket.RequestorMobileNo',
          RequestorAccountNo: '$Ticket.RequestorAccountNo',
          RequestorAadharNo: '$Ticket.RequestorAadharNo',
          TicketCategoryID: '$Ticket.TicketCategoryID',
          CropCategoryOthers: '$Ticket.CropCategoryOthers',
          CropStageMaster: '$Ticket.CropStageMaster',
          CropStageMasterID: '$Ticket.CropStageMasterID',
          TicketHeaderID: '$Ticket.TicketHeaderID',
          SupportTicketTypeID: '$Ticket.SupportTicketTypeID',
          RequestYear: '$Ticket.RequestYear',
          RequestSeason: '$Ticket.RequestSeason',
          TicketSourceID: '$Ticket.TicketSourceID',
          TicketDescription: '$Ticket.TicketDescription',
          LossDate: '$Ticket.LossDate',
          LossTime: '$Ticket.LossTime',
          OnTimeIntimationFlag: '$Ticket.OnTimeIntimationFlag',
          VillageName: '$Ticket.VillageName',
          ApplicationCropName: '$Ticket.ApplicationCropName',
          CropName: '$Ticket.CropName',
          AREA: '$Ticket.AREA',
          DistrictRequestorID: '$Ticket.DistrictRequestorID',
          PostHarvestDate: '$Ticket.PostHarvestDate',
          TicketStatusID: '$Ticket.TicketStatusID',
          StatusUpdateTime: '$Ticket.StatusUpdateTime',
          StatusUpdateUserID: '$Ticket.StatusUpdateUserID',
          ApplicationNo: '$Ticket.ApplicationNo',
          InsuranceCompanyCode: '$Ticket.InsuranceCompanyCode',
          InsuranceCompanyID: '$Ticket.InsuranceCompanyID',
          InsurancePolicyNo: '$Ticket.InsurancePolicyNo',
          InsurancePolicyDate: '$Ticket.InsurancePolicyDate',
          InsuranceExpiryDate: '$Ticket.InsuranceExpiryDate',
          BankMasterID: '$Ticket.BankMasterID',
          AgentUserID: '$Ticket.AgentUserID',
          SchemeID: '$Ticket.SchemeID',
          AttachmentPath: '$Ticket.AttachmentPath',
          HasDocument: '$Ticket.HasDocument',
          Relation: '$Ticket.Relation',
          RelativeName: '$Ticket.RelativeName',
          SubDistrictID: '$Ticket.SubDistrictID',
          SubDistrictName: '$Ticket.SubDistrictName',
          PolicyPremium: '$Ticket.PolicyPremium',
          PolicyArea: '$Ticket.PolicyArea',
          PolicyType: '$Ticket.PolicyType',
          LandSurveyNumber: '$Ticket.LandSurveyNumber',
          LandDivisionNumber: '$Ticket.LandDivisionNumber',
          PlotVillageName: '$Ticket.PlotVillageName',
          PlotDistrictName: '$Ticket.PlotDistrictName',
          PlotStateName: '$Ticket.PlotStateName',
          ApplicationSource: '$Ticket.ApplicationSource',
          CropShare: '$Ticket.CropShare',
          IFSCCode: '$Ticket.IFSCCode',
          FarmerShare: '$Ticket.FarmerShare',
          CropSeasonName: '$Ticket.CropSeasonName',
          TicketSourceName: '$Ticket.TicketSourceName',
          TicketCategoryName: '$Ticket.TicketCategoryName',
          TicketStatus: '$Ticket.TicketStatus',
          InsuranceCompany: '$Ticket.InsuranceCompany',
          TicketTypeName: '$Ticket.TicketTypeName',
          StateMasterName: '$Ticket.StateMasterName',
          DistrictMasterName: '$Ticket.DistrictMasterName',
          TicketHeadName: '$Ticket.TicketHeadName',
          BMCGCode: '$Ticket.BMCGCode',
          BusinessRelationName: '$Ticket.BusinessRelationName',
          CropLossDetailID: '$Ticket.CropLossDetailID',
          CallingUniqueID: '$Ticket.CallingUniqueID',
          CallingInsertUserID: '$Ticket.CallingInsertUserID',
          CropStage: '$Ticket.CropStage',
          CategoryHeadID: '$Ticket.CategoryHeadID',
          Sos: '$Ticket.Sos',
          IsSos: '$Ticket.IsSos',
          TicketNCIPDocketNo: '$Ticket.TicketNCIPDocketNo',
          FilterDistrictRequestorID: '$Ticket.FilterDistrictRequestorID',
          FilterStateID: '$Ticket.FilterStateID',
          SchemeName: '$Ticket.SchemeName',
          InsertUserID: '$Ticket.InsertUserID',
          InsertIPAddress: '$Ticket.InsertIPAddress',
          UpdateUserID: '$Ticket.UpdateUserID',
          AgentName: '$Ticket.AgentName',
          CreatedBY: '$Ticket.CreatedBY',
          CallingUserID: '$Ticket.CallingUserID',

          TicketReOpenDate: {
            $cond: {
              if: {
                $or: [
                  { $eq: ['$Ticket.TicketReOpenDate', null] },
                  { $eq: ['$Ticket.TicketReOpenDate', ''] },
                ],
              },
              then: null,
              else: {
                $dateToString: {
                  date: { $toDate: '$Ticket.TicketReOpenDate' },
                  format: '%Y-%m-%dT%H:%M:%S',
                  timezone: 'Asia/Kolkata',
                },
              },
            },
          },

          InsertDateTime: {
            $cond: {
              if: {
                $or: [
                  { $eq: ['$Ticket.InsertDateTime', null] },
                  { $eq: ['$Ticket.InsertDateTime', ''] },
                ],
              },
              then: null,
              else: {
                $dateToString: {
                  date: { $toDate: '$Ticket.InsertDateTime' },
                  format: '%Y-%m-%dT%H:%M:%S',
                  timezone: 'Asia/Kolkata',
                },
              },
            },
          },

          UpdateDateTime: {
            $cond: {
              if: {
                $or: [
                  { $eq: ['$Ticket.UpdateDateTime', null] },
                  { $eq: ['$Ticket.UpdateDateTime', ''] },
                ],
              },
              then: null,
              else: {
                $dateToString: {
                  date: { $toDate: '$Ticket.UpdateDateTime' },
                  format: '%Y-%m-%dT%H:%M:%S',
                  timezone: 'Asia/Kolkata',
                },
              },
            },
          },

          SowingDate: {
            $cond: {
              if: {
                $or: [
                  { $eq: ['$Ticket.SowingDate', null] },
                  { $eq: ['$Ticket.SowingDate', ''] },
                ],
              },
              then: null,
              else: {
                $dateToString: {
                  date: { $toDate: '$Ticket.SowingDate' },
                  format: '%Y-%m-%dT%H:%M:%S',
                  timezone: 'Asia/Kolkata',
                },
              },
            },
          },

          CreatedAt: {
            $dateToString: {
              date: { $toDate: '$Ticket.Created' },
              format: '%Y-%m-%dT%H:%M:%S',
              timezone: 'Asia/Kolkata',
            },
          },
        },
      },
    ];
  }

  async EscalationHistoryTrailService(payload: any) {
    try {
      const SupportTicketID = Number(payload?.SupportTicketID);

      if (!SupportTicketID || Number.isNaN(SupportTicketID)) {
        return {
          data: {},
          message: {
            msg: 'Failed - Missing required field(s): SupportTicketID',
            code: '0',
          },
        };
      }

      const pipeline = [
        {
          $match: {
            SupportTicketID,
          },
        },
        {
          $project: {
            _id: 1,
            SupportTicketID: 1,
            SupportTicketNo: 1,
            TicketStatusID: 1,
            TicketStatus: 1,
            assignedBy: 1,
            assignedTo: 1,
            AssignedDate: 1,
            AssigneeStateID: 1,
            AssigneeMobileNo: 1,
            AssigneRoleName: 1,
            AssigneeRoleID: 1,
            DistrictID: 1,
            IsActive: 1,
            UpdatedDate: 1,
            CreatedDate: 1,
            InsuranceCompanyName: 1,
            assignedByName: 1,
            assignToName: 1,
            Comment: { $ifNull: ['$TicketComment', ''] },
            PreviousRoleName: 1,
            PreviousRoleId: 1,
          },
        },
      ];

      const historyInfo = await this.db
        .collection('Ticket_Assignment_History')
        .aggregate(pipeline, { allowDiskUse: true })
        .toArray();

      if (!Array.isArray(historyInfo) || historyInfo.length === 0) {
        return {
          data: {},
          message: {
            msg: 'Failed - No Record Found For History',
            code: '0',
          },
        };
      }
      const response = { data: historyInfo };
      return {
        data: response,
        message: {
          msg: 'Success',
          code: '1',
        },
      };
    } catch (err) {
      console.error('EscalationHistoryTrailService Error:', err);
      return {
        data: {},
        message: {
          msg: 'Internal Server Error',
          code: '0',
        },
      };
    }
  }
}
