---
layout: default
title: Acyclovir
parent: Model Prediction Only (L5)
nav_order: 20
evidence_level: L5
indication_count: 10
last_modified_at: 2026-11-24
description: "Acyclovir: predicted new indication Punctate epithelial keratoconjunctivitis (evidence level L5). Approved use: Herpes simplex infection, herpes zoster, chickenpox, herpes labialis…"
monitor_inn: "Acyclovir"
predicted_indications: ["punctate epithelial keratoconjunctivitis", "common wart", "post-infectious neuralgia", "hepatitis C induced liver cirrhosis", "eosinophilic pustular folliculitis", "sequela of COVID-19", "vulvovaginal candidiasis", "papular urticaria", "disease of orbital region", "epidemic keratoconjunctivitis"]
---

# Acyclovir
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **10** 
{: .fs-6 .fw-300 }

---

## Table of Contents
{: .no_toc .text-delta }

1. TOC
{:toc}

---

<div id="pharmacist" markdown="1">

## Pharmacist Assessment Report

</div>

## Acyclovir: From Herpesvirus Infections to Punctate Epithelial Keratoconjunctivitis
{: .text-alpha }

## One-Sentence Summary

Acyclovir is an antiviral drug originally used for herpes simplex infections, herpes zoster, chickenpox, herpes labialis, herpes simplex encephalitis and genital herpes.
The TxGNN model's top-ranked prediction is **punctate epithelial keratoconjunctivitis**, but there are **no clinical trials** and only **2 publications** (case series and case reports, neither showing acyclovir benefit) behind it.
The best-supported repurposing direction in the data is **common wart** (4 clinical trials and several randomized comparisons of intralesional acyclovir), so this report also covers it.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Herpes simplex infection, herpes zoster, chickenpox, herpes labialis, herpes simplex encephalitis, genital herpes (the New Zealand licence records contain no indication text) |
| Predicted New Indication | Punctate epithelial keratoconjunctivitis (top-ranked); common wart (best evidence, rank 2) |
| TxGNN Prediction Score | 0.9967 (punctate epithelial keratoconjunctivitis); 0.9946 (common wart) |
| Evidence Level | L5 for punctate epithelial keratoconjunctivitis; L2 for common wart |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (4 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 4 |
| Recommended Decision | Hold for punctate epithelial keratoconjunctivitis; Proceed with Guardrails (research question) for common wart |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for acyclovir: "Acyclovir is a synthetic purine nucleoside analogue with in vitro and in vivo inhibitory activity against herpes simplex virus types 1 (HSV-1), 2 (HSV-2), and varicella-zoster virus (VZV). The inhibitory activity of acyclovir is highly selective due to its affinity for the enzyme thymidine kinase (TK) encoded by HSV and VZV." ([DailyMed: acyclovir prescribing information, REMEDYREPACK INC.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=499c6a98-0614-4ded-8526-909942bae8a4), label version 2026-06-26; accessed 2026-11-19.) Acyclovir is a guanosine analogue known to inhibit herpesvirus DNA polymerase after activation by viral thymidine kinase. Its efficacy in herpes simplex and varicella-zoster infections is well established.

**Punctate epithelial keratoconjunctivitis (rank 1).** This condition can have a herpetic or adenoviral component, which explains the model's high score. However, the literature retrieved concerns microsporidial keratoconjunctivitis and drug-induced corneal lipidosis in AIDS, neither of which responds to acyclovir. The score is a model prediction without clinical support.

**Common wart (rank 2).** Warts are caused by HPV, which lacks the viral thymidine kinase needed to activate acyclovir, so the standard mechanism does not apply. Proposed mechanisms include inhibition of host or viral DNA synthesis and immunomodulation, but these remain uncertain. Even so, several small randomized trials of intralesional acyclovir report clinical responses, which is why this is the most credible direction.

**Other predictions.** Most lower-ranked predictions are weak. Acyclovir has no antifungal activity (vulvovaginal candidiasis), no activity against HCV (hepatitis C cirrhosis), and no expected activity against adenovirus (epidemic keratoconjunctivitis). Post-infectious neuralgia, eosinophilic pustular folliculitis and papular urticaria have no supporting studies. "Disease of orbital region" largely overlaps with existing herpetic labels (herpes zoster ophthalmicus, herpetic keratitis), so it is an extension to ocular sites rather than novel repurposing. Sequelae of COVID-19 are supported only indirectly, through acyclovir treating herpesvirus reactivation.

## Clinical Trial Evidence

No clinical trials are registered for the top-ranked prediction, punctate epithelial keratoconjunctivitis. The table below shows trials for the best-supported prediction, common wart.

| Trial Number | Phase | Status | Enrollment | Key Findings |
|---------|------|------|------|---------|
| [NCT06261684](https://clinicaltrials.gov/study/NCT06261684) | Phase 2/3 | Unknown | 92 | Randomized trial of intralesional acyclovir vs cryotherapy in plantar warts; most direct efficacy evidence, active comparator |
| [NCT05429151](https://clinicaltrials.gov/study/NCT05429151) | Phase 4 | Unknown | 40 | Intralesional acyclovir vs Candida antigen in plantar warts |
| [NCT05324904](https://clinicaltrials.gov/study/NCT05324904) | Not applicable | Unknown | 44 | Intralesional vitamin D3 vs intralesional acyclovir in plantar warts |
| [NCT07448844](https://clinicaltrials.gov/study/NCT07448844) | Phase 4 | Recruiting | 40 | Intralesional vitamin D3 vs acyclovir in cutaneous viral warts; no results yet |

<!-- review:begin nz-ct-20261224-acyclovir-1 -->

## Registered Trials for the Predicted Indications

The table lists registered clinical trials that name acyclovir and that were found for the predicted indications shown on this page. The entries are reproduced from the registry record (ClinicalTrials.gov); registration is not evidence that the drug works for the indication, and nothing in this table changes the evidence level or the recommendation on this page.

| Predicted indication | Trial | Phase | Status | Enrolment | Start | Completion |
|------|------|------|------|------|------|------|
| common wart | [NCT05429151](https://clinicaltrials.gov/study/NCT05429151) | Phase 4 | Unknown | 40 | 2022-06-13 | 2023-05-01 |
| common wart | [NCT07448844](https://clinicaltrials.gov/study/NCT07448844) | Phase 4 | Recruiting | 40 | 2026-02-20 | 2026-09-20 |
| common wart | [NCT06261684](https://clinicaltrials.gov/study/NCT06261684) | Phase 2/3 | Unknown | 92 | 2023-10-01 | 2024-10-01 |
| common wart | [NCT05324904](https://clinicaltrials.gov/study/NCT05324904) | Not applicable | Unknown | 44 | 2022-10 | 2023-11 |
| disease of orbital region | [NCT00031447](https://clinicaltrials.gov/study/NCT00031447) | Phase 3 | Completed | 29 | 1999-08 | 2008-04 |
| disease of orbital region | [NCT03389191](https://clinicaltrials.gov/study/NCT03389191) | Not applicable | Unknown | 30 | 2017-01 | 2021-12 |
| disease of orbital region | [NCT00000693](https://clinicaltrials.gov/study/NCT00000693) | Not applicable | Completed | 25 | – | 1992-03 |
| disease of orbital region | [NCT06757907](https://clinicaltrials.gov/study/NCT06757907) | Not applicable | Completed | 20 | 2024-10-01 | 2024-12-25 |

Source: trial registry records collected for this report (ClinicalTrials.gov); 8 records matched the predicted indications on this page. Checked 2026-12-24.

<!-- review:end nz-ct-20261224-acyclovir-1 -->

## Literature Evidence

The two publications for punctate epithelial keratoconjunctivitis (PMIDs 21934222 and 7825685) are a microsporidial case series and an AIDS corneal lipidosis report and do not support the prediction. The table below shows the most relevant literature for common wart.

<!-- review:begin nz-lic-20261106-acyclovir-1 -->

> **Review correction (2026-11-06)**: Originally stated: "All 4 licences are valid (4 of 4), and no indication text is recorded." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-acyclovir-1 -->

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [40889709](https://pubmed.ncbi.nlm.nih.gov/40889709/) | 2026 | RCT | J Am Acad Dermatol | Intralesional acyclovir vs cryotherapy in plantar warts |
| [38822848](https://pubmed.ncbi.nlm.nih.gov/38822848/) | 2024 | RCT | Arch Dermatol Res | Intralesional acyclovir vs hepatitis B vaccine in resistant plantar warts (48 patients) |
| [41686619](https://pubmed.ncbi.nlm.nih.gov/41686619/) | 2026 | Systematic review / network meta-analysis | Medicine | Compares treatments for cutaneous warts; intralesional acyclovir described as a novel option |
| [40488756](https://pubmed.ncbi.nlm.nih.gov/40488756/) | 2025 | Comparative study | Arch Dermatol Res | Intralesional acyclovir vs 5-fluorouracil in recalcitrant warts |
| [40056255](https://pubmed.ncbi.nlm.nih.gov/40056255/) | 2025 | Comparative clinical trial | Arch Dermatol Res | Intralesional acyclovir vs quadrivalent HPV vaccine in recalcitrant warts (60 patients) |
| [37303436](https://pubmed.ncbi.nlm.nih.gov/37303436/) | 2023 | Comparative study | Cureus | Intralesional acyclovir vs PPD immunotherapy in viral warts |
| [34412535](https://pubmed.ncbi.nlm.nih.gov/34412535/) | 2022 | Clinical study | J Cutan Med Surg | Intralesional acyclovir as a potential option for cutaneous warts |
| [38793636](https://pubmed.ncbi.nlm.nih.gov/38793636/) | 2024 | Case reports and review | Viruses | Remission of HPV-related disease (e.g. penile condyloma) with acyclovir or valaciclovir |
| [26885794](https://pubmed.ncbi.nlm.nih.gov/26885794/) | 2016 | Case report | J Drugs Dermatol | Persistent plantar warts resolved after oral acyclovir given for herpes zoster |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2490803 | ViruPOS | Aciclovir | Eye oint 3% | Yes |
| 471704 | Lovir | Aciclovir | Tab dispersible 200 mg | Yes |
| 471690 | Lovir | Aciclovir | Tab dispersible 400 mg | Yes |
| 471712 | Lovir | Aciclovir | Tab dispersible 800 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-acyclovir-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for acyclovir. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Pharmacokinetics | "The pharmacokinetics of acyclovir after intravenous administration have been evaluated in adult patients with normal renal function during Phase 1/2 studies after single doses ranging from 0.5 mg/kg to 15 mg/kg and after multiple doses ranging from 2.5 to 15 mg/kg every 8 hours. Proportionality between dose and plasma levels is seen after single doses or at steady state after multiple dosing. Average steady-state peak and trough concentrations from 1-hour infusions administered every 8 hours are given in Table 1." |

Source: [DailyMed: acyclovir prescribing information, Zydus Pharmaceuticals (USA) Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=69a98000-adef-4323-89a7-09e035a257d4), label version 2021-11-29; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-acyclovir-1 -->

<!-- review:begin nz-lsmpc-20261225-acyclovir-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for ViruPOS, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Treatment of herpes simplex keratitis.

Source: [ViruPOS — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/v/ViruPOSoint.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2490803; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-acyclovir-1 -->

## Safety Considerations

- **Disease associations from the knowledge graph (not label text):** The knowledge graph links acyclovir to contraindication edges with conditions including kidney disease and impaired renal function, hypertension, diabetes mellitus and diabetic ketoacidosis, hyperglycemia, adrenocortical insufficiency (Addison disease), obesity, stroke and cerebrovascular disorders, myocardial infarction, hemolytic-uremic syndrome, thrombocytopenic purpura, hemoglobinopathy, peripheral vascular disease and related vascular conditions, and skin atrophy. These are model-derived associations and need verification against the official label.
- **Drug interactions:** The database lists 100 interactions. Moderate-level interactions include balsalazide, mesalazine, olsalazine, sulfasalazine and trospium. Others, such as amphotericin B, metformin, morphine and omeprazole, have unclassified severity.

Please refer to the package insert for the official warnings and contraindications.

## Conclusion and Next Steps

**Decision: Hold for punctate epithelial keratoconjunctivitis; Proceed with Guardrails (research question) for common wart**

**Rationale:**
- The top-ranked prediction, punctate epithelial keratoconjunctivitis, rests only on a model score (L5), with no trials and no supportive literature. Common wart is the best-supported direction (L2): one Phase 2/3 trial and several randomized comparisons, but the trials are small, mostly single-centre, use active comparators rather than placebo, and the mechanism is uncertain.

<!-- review:begin nz-lic-20261106-acyclovir-2 -->

> **Review correction (2026-11-06)**: Originally stated: "Common wart is the best-supported direction (L2): one Phase 2/3 trial and several randomized comparisons, but the trials are small, mostly single-centre, use active comparators rather than placebo, and the mechanism is uncertain. / The drug is marketed in this country, with 4 valid licences out of 4." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-acyclovir-2 -->

**To proceed, the following is needed:**
- Medsafe package insert warnings and contraindications (a blocking gap for safety screening)
- Mechanism of action data from DrugBank
- Placebo-controlled, adequately powered trials of intralesional acyclovir in warts, with published results for the Phase 2/3 trial
- Confirmation of which intralesional formulation and route would be used, given that the former licences cover only oral dispersible tablets and an eye ointment
- Review of the knowledge-graph contraindication associations (especially renal impairment) against official labelling

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "All 4 licences are valid (4 of 4), and no indication text is recorded" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "The drug is marketed in this country, with 4 valid licences out of 4" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Currently, detailed mechanism of action data is not available" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: acyclovir prescribing information, REMEDYREPACK INC.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=499c6a98-0614-4ded-8526-909942bae8a4) |
| 2026-12-24 | Pharmacokinetics section added (Pharmacokinetics), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: acyclovir prescribing information, Zydus Pharmaceuticals (USA) Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=69a98000-adef-4323-89a7-09e035a257d4) |
| 2026-12-24 | Registered trials for the predicted indications listed (8 records), quoted from the trial registry entries | Added a sourced section | [ClinicalTrials.gov](https://clinicaltrials.gov/) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for ViruPOS added as a quotation | Added a sourced section | [ViruPOS — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/v/ViruPOSoint.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

