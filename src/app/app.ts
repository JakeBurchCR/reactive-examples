import { AsyncPipe } from '@angular/common';
import { Component, signal } from '@angular/core';
import {
  combineLatest,
  distinctUntilChanged,
  filter,
  map,
  mergeMap,
  of,
  shareReplay,
  Subject,
  switchMap,
  take,
  takeUntil,
  tap,
} from 'rxjs';

@Component({
  selector: 'app-root',
  imports: [AsyncPipe],
  templateUrl: './app.html',
  styleUrl: './app.scss',
})
export class App {
  protected readonly title = signal('reactive-examples');

  public http = of({ value: 0 });
  public context = {
    agency: of({ id: '42' }),
    company: of({ id: '1' }, { id: '2' }, { id: '3' }),
    repeatIdCompanies: of({ id: '1' }, { id: '1', color: 'pink' }, { id: '1', color: 'blue' }),
    dudSubject: new Subject(),
    additionalDudSubject: new Subject(),
    repeatValue: of('1', '1'),
  };

  private readonly destroy = new Subject<void>();

  public ngOnInit(): void {
    /**
     * EXAMPLE 1: subscribing to observables in the class
     */
    this.http.subscribe((http) =>
      console.log(
        'EXAMPLE 1: subscribing to observables in the class; http =',
        JSON.stringify(http)
      )
    );

    console.log('--------------------------------------------');

    /**
     * EXAMPLE 2: subscribing to long-lived observable
     */
    this.context.company.subscribe((company) =>
      console.log('EXAMPLE 2: This will keep emitting forever; company =', JSON.stringify(company))
    );

    console.log('--------------------------------------------');

    /**
     * EXAMPLE 3: only taking a long-lived observable once
     */
    this.context.company
      .pipe(take(1))
      .subscribe((company) =>
        console.log('EXAMPLE 3: This can only emit once; company =', JSON.stringify(company))
      );

    console.log('--------------------------------------------');

    /**
     * EXAMPLE 4: completing observables during component cleanup
     */
    this.context.company
      .pipe(takeUntil(this.destroy))
      .subscribe((company) =>
        console.log(
          'EXAMPLE 4: This will emit until the component is destroyed/ company =',
          JSON.stringify(company)
        )
      );

    console.log('--------------------------------------------');

    /**
     * EXAMPLE 6: mapping from the company id
     */
    this.context.company
      .pipe(
        take(1),
        map((company) => company.id)
      )
      .subscribe((companyId) =>
        console.log(
          'EXAMPLE 6: This will emit the company id from the first emission; companyId =',
          companyId
        )
      );

    console.log('--------------------------------------------');

    /**
     * EXAMPLE 7: tapping into the company emission
     */
    this.context.company
      .pipe(
        take(1),
        tap((company) =>
          console.log(
            'EXAMPLE 7: this will appear in the console before the observable emits; company =' +
              JSON.stringify(company)
          )
        )
      )
      .subscribe((company) =>
        console.log(
          'EXAMPLE 7: This will emit the company from the first emission; company =',
          JSON.stringify(company)
        )
      );

    console.log('--------------------------------------------');

    /**
     * EXAMPLE 8: switching observables
     */
    this.context.company
      .pipe(
        switchMap((company) => {
          console.log('EXAMPLE 8: this is the value pre-switch =', company);
          return this.context.agency;
        })
      )
      .subscribe((agency) =>
        console.log('EXAMPLE 8: This will emit the agency; agency =', JSON.stringify(agency))
      );

    console.log('--------------------------------------------');

    /**
     * EXAMPLE 9: EXAMPLE 8 but with mergeMap
     */
    this.context.company
      .pipe(
        mergeMap((company) => {
          console.log('EXAMPLE 9: this is the value pre-switch =', company);
          return this.context.agency;
        })
      )
      .subscribe((agency) =>
        console.log('EXAMPLE 9: This will emit the agency; agency =', JSON.stringify(agency))
      );

    console.log('--------------------------------------------');

    /**
     * EXAMPLE 10: EXAMPLE 9 but with mergeMap
     */
    this.context.company
      .pipe(
        mergeMap((company) => {
          console.log('EXAMPLE 10: this is the value pre-switch =', company);
          return this.context.agency;
        })
      )
      .subscribe((agency) =>
        console.log('EXAMPLE 10: This will emit the agency; agency =', JSON.stringify(agency))
      );

    console.log('--------------------------------------------');

    /**
     * EXAMPLE 11: combining observables with combineLatest
     */
    combineLatest([this.context.agency, this.context.company]).subscribe((companyAndAgency) =>
      console.log(
        'EXAMPLE 11: This will emit an array containing the agency and company; companyAndAgency =',
        JSON.stringify(companyAndAgency)
      )
    );

    console.log('--------------------------------------------');

    /**
     * EXAMPLE 12: combining observables with combineLatest
     */
    combineLatest([this.context.agency, this.context.company, this.context.dudSubject]).subscribe(
      (companyAgencyAndDudSubject) =>
        console.log(
          'EXAMPLE 11: This will emit nothing because not all of the sources completed; companyAgencyAndDudSubject =',
          JSON.stringify(companyAgencyAndDudSubject)
        )
    );

    console.log('--------------------------------------------');

    /**
     * EXAMPLE 13: filtering out emissions
     */
    this.context.company
      .pipe(filter((company) => company.id === '3'))
      .subscribe((company) =>
        console.log(
          'EXAMPLE 13: This will emit only the companies that meet the criteria; currently it is =',
          JSON.stringify(company)
        )
      );

    console.log('--------------------------------------------');

    /**
     * EXAMPLE 14: filtering out emissions
     */
    this.context.repeatValue
      .pipe(distinctUntilChanged())
      .subscribe((repeatValue) =>
        console.log(
          'EXAMPLE 14: This will emit only once because the value does not change; it is =',
          JSON.stringify(repeatValue)
        )
      );

    console.log('--------------------------------------------');

    /**
     * EXAMPLE 15: limitations of distinctUntilChanged
     */
    this.context.repeatIdCompanies
      .pipe(distinctUntilChanged())
      .subscribe((repeatIdCompanies) =>
        console.log(
          'EXAMPLE 15: This will emit three times because limitations; currently it is =',
          JSON.stringify(repeatIdCompanies)
        )
      );

    console.log('--------------------------------------------');

    /**
     * EXAMPLE 16: distinctUntilChanged with custom comparison function
     */
    this.context.repeatIdCompanies
      .pipe(distinctUntilChanged((prev, next) => prev.id === next.id))
      .subscribe((repeatIdCompanies) =>
        console.log(
          'EXAMPLE 16: This will emit once because we wrote our own comparison function; it is =',
          JSON.stringify(repeatIdCompanies)
        )
      );

    console.log('--------------------------------------------');

    /**
     * EXAMPLE 17: what happens when you don't share emissions
     */
    const additionalDudSubject = this.context.additionalDudSubject.pipe(
      tap(() => console.log('EXAMPLE 17: This will emit twice because there are two subscriptions'))
    );

    additionalDudSubject.subscribe();
    additionalDudSubject.subscribe();

    /**
     * EXAMPLE 18: what happens when you share the latest emission
     */
    const sharedAdditionalDudSubject = this.context.additionalDudSubject.pipe(
      tap(() => console.log('EXAMPLE 18: This will emit once because we shared the emission')),
      shareReplay()
    );

    sharedAdditionalDudSubject.subscribe();
    sharedAdditionalDudSubject.subscribe();

    this.context.additionalDudSubject.next('1');
  }

  public ngOnDestroy(): void {
    this.destroy.next();
    this.destroy.complete();
  }
}
